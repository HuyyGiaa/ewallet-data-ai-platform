"""Build and verify fail-closed release plans from typed release units.

A plan is built once from the release request (``scripts/ci/release_request.py``) and the image
manifest (``scripts/ci/cloud_build.py``), then re-verified immediately before dispatch against the
catalog, the release units, the checkout and the manifest bytes. Every gate fails closed:

* the release branch must name a release group (``release/<group>``); an unknown branch no longer
  "keeps the whole scope", so a change-detection scope can never select a deployment by itself;
* at least one CI component of the group must have changed;
* production needs an explicit production stage, a manual approver (distinct from the person who
  triggered the build, except the recorded single-owner approval of ``release/streaming``), a declared
  production identity, and no blocked unit;
* every consumed image must be pinned by digest, built from the release SHA and present in the
  manifest; the manifest's SHA-256 is recorded so a stale or edited manifest is refused;
* units are ordered by their declared dependencies, and a dependency outside the release is an
  error rather than an implicit redeploy;
* the rehearsal build covers the group's production images too, so production promotes exactly the
  images that were built, scanned and rehearsed for this SHA;
* the plan records the group's executor; a Jenkins-executed group (``release/streaming``, the D1
  exception) is bound to the streaming release identity and context, and no operator group may name
  that identity;
* plans of the previous schema (component ``handler`` dispatch) are refused outright.

Release intent. Every plan is a ``NORMAL_FORWARD_RELEASE`` (images built from the release SHA, as above)
unless the request names ``rollback_baseline``: an ``ATTESTED_BASELINE_ROLLBACK``, the one narrow
exception the owner approved (P2-B.2). Its images are exactly the image pair of that baseline in the
reviewed streaming production contract (``baselines``: the P1 Cloud Build, tied to both digests by
``streaming_release attest-baseline``), never digests from the request, and never presented as built
from the release SHA (the manifest entries say ``attested_baseline``). Only the Jenkins-executed
``release/streaming`` group (single ``streaming-stateful`` production unit) has it; a manifest entry
not built from the release SHA is refused in every other plan. The executor then requires the
baseline to be the verified previous deployment (its release receipt) and the state to be compatible.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from scripts.ci.catalog import Catalog, CatalogError, load_catalog
from scripts.ci.release_units import ReleaseUnitError, ReleaseUnits, load_release_units


class ReleasePolicyError(ValueError):
    """A release request or plan violates the approved deployment policy."""


SCHEMA_VERSION = 2
ROOT = Path(__file__).resolve().parents[2]
NORMAL, ROLLBACK = "NORMAL_FORWARD_RELEASE", "ATTESTED_BASELINE_ROLLBACK"
ROLLBACK_UNVERIFIED = "BLOCKED_ROLLBACK_TARGET_UNVERIFIED"
BASELINE_ID = re.compile(r"[a-z0-9][a-z0-9.-]{1,62}")
# Production approval mode. Owner decision P2-C D1: EDAI-2 has a single owner operating Jenkins, so for
# release/streaming only, the Jenkins admin who triggered the build may also answer the manual production
# approval step. It is still a manual Jenkins input (never automatic) and is recorded as SINGLE_OWNER, never as a
# two-person approval. Every other group (Agent/LLM D1 included) keeps a distinct approver.
TWO_PERSON, SINGLE_OWNER = "TWO_PERSON", "SINGLE_OWNER"
SINGLE_OWNER_BRANCHES = frozenset({"release/streaming"})
SHA_PATTERN = re.compile(r"[0-9a-f]{40}")
DIGEST_PATTERN = re.compile(r"[a-z0-9.-]+(?::[0-9]+)?/[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}")
RELEASE_BRANCH_PATTERN = re.compile(r"release/[A-Za-z0-9._/-]+")
ALLOWED_ENVIRONMENTS = frozenset({"dev", "gcp", "gke-cpu"})
STAGES = frozenset({"rehearsal", "production"})
# A plan naming one of these is stale or hand-edited: they were reachable only through the
# removed component-handler dispatch (P0 finding CICD-P0-F01).
FORBIDDEN_HANDLERS = ("scripts/llm_agent/deploy_atomic.sh", "scripts/mlops/deploy_kfp.sh",
                      "scripts/mlops/deploy_mlflow.sh")


@dataclass(frozen=True)
class ReleaseRequest:
    requested: bool
    owner_approved: bool
    owner_approval: str
    branch: str
    git_sha: str
    checkout_sha: str
    environment: str
    kube_context: str
    components: tuple[str, ...]
    image_manifest_path: str
    evidence_dir: str
    stage: str = "rehearsal"
    triggered_by: str = ""
    production_identity: str = ""
    rollback_baseline: str = ""


def attested_rollback(units: ReleaseUnits, branch: str, baseline_id: str, root: Path = ROOT) -> dict[str, str]:
    """Image name -> digest of the attested baseline an explicit rollback targets, from the reviewed contract."""

    from scripts.ci import streaming_release

    try:
        group = units.group(branch)
    except ReleaseUnitError as error:
        raise ReleasePolicyError(str(error)) from error
    production = [units.units[name] for name in group.production]
    _require(group.executor == "jenkins" and len(production) == 1 and production[0].kind == "streaming-stateful",
             f"{ROLLBACK_UNVERIFIED}: an attested baseline rollback exists only for the Jenkins-executed streaming "
             f"release, not {branch}")
    try:
        contract = streaming_release.load_contract(root / str(production[0].contract))
    except (OSError, ValueError, streaming_release.StreamingReleaseError) as error:
        raise ReleasePolicyError(f"{ROLLBACK_UNVERIFIED}: streaming contract: {error}") from error
    baseline = next((b for b in contract.get("baselines", []) if b["id"] == baseline_id), None)
    _require(baseline is not None, f"{ROLLBACK_UNVERIFIED}: {baseline_id!r} is no attested baseline of the reviewed "
                                   f"contract {production[0].contract}")
    return dict(baseline["images"])  # type: ignore[index]


def baseline_manifest(units: ReleaseUnits, request: ReleaseRequest, root: Path = ROOT) -> dict[str, Any]:
    """The image manifest of an attested baseline rollback (instead of Cloud Build: nothing is built)."""

    _require(bool(request.rollback_baseline), "baseline-manifest needs a rollback_baseline request")
    images = attested_rollback(units, request.branch, request.rollback_baseline, root)
    return {"git_sha": request.git_sha, "builder": "attested-baseline", "images": {
        name: {"digest_ref": ref, "revision": f"attested-baseline:{request.rollback_baseline}",
               "attested_baseline": request.rollback_baseline} for name, ref in sorted(images.items())}}


def _executor_identity(units: ReleaseUnits, branch: str, stage: str, identity: str, context: str) -> str:
    """The group's executor; production identities are pinned to it (D1 and its streaming exception)."""

    from scripts.ci import streaming_identity

    try:
        executor = units.group(branch).executor
    except ReleaseUnitError as error:
        raise ReleasePolicyError(str(error)) from error
    if stage == "production" and executor == "jenkins":
        _require(identity == streaming_identity.PRINCIPAL and context == streaming_identity.CONTEXT,
                 f"release group {branch} is executed by Jenkins only as {streaming_identity.PRINCIPAL} in context "
                 f"{streaming_identity.CONTEXT}")
    if stage == "production" and executor != "jenkins":
        _require(identity != streaming_identity.PRINCIPAL,
                 "the streaming release identity may not deploy an operator-executed release (owner decision D1)")
    return executor


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ReleasePolicyError(message)


def manifest_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest_images(manifest: dict[str, Any], git_sha: str,
                    baseline: tuple[str, dict[str, str]] | None = None) -> dict[str, str]:
    """Image name -> digest reference, after checking every entry's identity.

    An empty ``images`` object is valid (a release of image-less units, such as the Prompt Management
    gate); a unit that needs an image still fails on the missing digest. With ``baseline`` (an attested
    baseline rollback: id, image pair) the manifest must be exactly that pair, every entry marked with
    that baseline; without it no entry may claim a baseline or another revision.
    """

    _require(isinstance(manifest, dict), "image manifest must be an object")
    _require(manifest.get("git_sha") == git_sha, "image manifest git SHA must match the release SHA")
    images = manifest.get("images", {})
    _require(isinstance(images, dict), "image manifest images must be an object")
    result: dict[str, str] = {}
    for name, image in images.items():
        _require(isinstance(name, str) and isinstance(image, dict), "image entries must be named objects")
        reference = image.get("digest_ref")
        _require(isinstance(reference, str) and DIGEST_PATTERN.fullmatch(reference) is not None,
                 f"image {name} must use an immutable digest")
        if baseline is None:
            _require("attested_baseline" not in image,
                     f"{ROLLBACK_UNVERIFIED}: image {name} is an attested baseline image, a target only of an explicit "
                     "rollback release")
            revision = image.get("revision", git_sha)
            _require(revision == git_sha, f"image {name} was built from {revision}, not the release SHA")
        else:
            _require(image.get("attested_baseline") == baseline[0] and baseline[1].get(name) == reference,
                     f"{ROLLBACK_UNVERIFIED}: image {name} {reference} is not baseline {baseline[0]}'s attested image")
        result[name] = reference
    if baseline is not None:
        _require(set(result) == set(baseline[1]), f"{ROLLBACK_UNVERIFIED}: the manifest must hold exactly the attested "
                                                  f"pair {sorted(baseline[1])}, not {sorted(result)}")
    return result


def approval_mode(branch: str, approver: str, triggered_by: str) -> str:
    """TWO_PERSON or SINGLE_OWNER for a production approval; anything else is refused."""

    _require(bool(triggered_by.strip()), "production needs the identity that triggered the build")
    _require(bool(approver.strip()), "production needs a manual approver")
    if approver.strip() != triggered_by.strip():
        return TWO_PERSON
    _require(branch in SINGLE_OWNER_BRANCHES,
             "production approval must come from someone other than the person who triggered the build "
             f"(single-owner approval exists only for {sorted(SINGLE_OWNER_BRANCHES)})")
    return SINGLE_OWNER


def _validate_request(request: ReleaseRequest) -> None:
    _require(request.requested, "deployment is disabled by default")
    _require(request.owner_approved and bool(request.owner_approval.strip()), "owner approval is required")
    _require(RELEASE_BRANCH_PATTERN.fullmatch(request.branch) is not None, "release branch must match release/<name>")
    _require(SHA_PATTERN.fullmatch(request.git_sha) is not None, "git SHA must be a full lowercase SHA")
    _require(SHA_PATTERN.fullmatch(request.checkout_sha) is not None and request.checkout_sha == request.git_sha,
             "checkout SHA must exactly match git SHA")
    _require(request.environment in ALLOWED_ENVIRONMENTS, "environment is not approved")
    _require(request.stage in STAGES, "release stage must be rehearsal or production")
    _require(bool(request.kube_context.strip()), "explicit kube context is required")
    _require(bool(request.image_manifest_path.strip()), "image manifest path is required")
    _require(bool(request.evidence_dir.strip()), "release evidence directory is required")
    _require(not request.rollback_baseline or BASELINE_ID.fullmatch(request.rollback_baseline) is not None,
             f"{ROLLBACK_UNVERIFIED}: rollback_baseline must be a baseline id")
    if request.stage == "production":
        approval_mode(request.branch, request.owner_approval, request.triggered_by)
        _require(bool(request.production_identity.strip()),
                 "production needs an explicit deployer identity (owner decision D1); Jenkins has none by default")


def select_units(units: ReleaseUnits, request: ReleaseRequest, catalog: Catalog) -> list[str]:
    """Ordered unit names a valid request deploys (no manifest needed: drives the image build)."""

    _validate_request(request)
    unknown = set(request.components) - set(catalog.components)
    _require(not unknown, f"unknown release components: {sorted(unknown)}")
    try:
        group = units.group(request.branch)
        names = units.ordered(group.units_for(request.stage))
    except ReleaseUnitError as error:
        raise ReleasePolicyError(str(error)) from error
    _require(bool(names), f"release group {request.branch} has no {request.stage} units")
    owned = {component for name in names for component in units.units[name].components}
    _require(bool(owned & set(request.components)),
             f"release group {request.branch} changes none of its components {sorted(owned)} in this scope")
    for name in names:
        unit = units.units[name]
        _require(unit.automation == "enabled", f"release unit {name} is not automated: {unit.blocked_reason}")
    return names


def required_images(units: ReleaseUnits, names: list[str], branch: str | None = None) -> list[str]:
    """Images the units need; with ``branch`` also the group's production images (built once, promoted later)."""

    production = list(units.group(branch).production) if branch else []
    return sorted({image for name in [*names, *production] for image in units.units[name].images})


def build_release_plan(catalog: Catalog, units: ReleaseUnits, request: ReleaseRequest,
                       image_manifest: dict[str, Any], manifest_digest: str, root: Path = ROOT) -> dict[str, Any]:
    """Return an executable plan only after every release gate passes."""

    names = select_units(units, request, catalog)
    baseline = ((request.rollback_baseline, attested_rollback(units, request.branch, request.rollback_baseline, root))
                if request.rollback_baseline else None)
    available = manifest_images(image_manifest, request.git_sha, baseline)
    planned = []
    for name in names:
        unit = units.units[name]
        missing = [image for image in unit.images if image not in available]
        _require(not missing, f"release unit {name} has no immutable digest for {missing}")
        planned.append({**unit.to_plan(), "images": {image: available[image] for image in unit.images}})
    _require(re.fullmatch(r"[0-9a-f]{64}", manifest_digest) is not None, "image manifest checksum is invalid")
    executor = _executor_identity(units, request.branch, request.stage, request.production_identity,
                                  request.kube_context)
    intent = {"intent": ROLLBACK, "rollback_baseline": request.rollback_baseline} if baseline else {"intent": NORMAL}
    if request.stage == "production":
        intent["approval_mode"] = approval_mode(request.branch, request.owner_approval, request.triggered_by)
    return {
        "schema_version": SCHEMA_VERSION,
        "policy_status": "PASS",
        **intent,
        "release_branch": request.branch,
        "stage": request.stage,
        "approved_by": request.owner_approval,
        "triggered_by": request.triggered_by,
        "production_identity": request.production_identity,
        "executor": executor,
        "git_sha": request.git_sha,
        "environment": request.environment,
        "kube_context": request.kube_context,
        "image_manifest_path": request.image_manifest_path,
        "image_manifest_sha256": manifest_digest,
        "evidence_dir": request.evidence_dir,
        "units": planned,
    }


def verify_release_plan(catalog: Catalog, units: ReleaseUnits, plan: dict[str, Any], *,
                        head_sha: str | None = None, manifest_path: Path | None = None, root: Path = ROOT) -> None:
    """Revalidate a serialized plan immediately before dispatch."""

    _require(isinstance(plan, dict), "release plan must be an object")
    text = json.dumps(plan)
    for handler in FORBIDDEN_HANDLERS:
        _require(handler not in text, f"release plan names the removed handler {handler}")
    _require(plan.get("schema_version") == SCHEMA_VERSION,
             "unsupported release plan schema (plans with component handlers are no longer accepted)")
    _require(plan.get("policy_status") == "PASS", "release plan policy status is not PASS")
    branch = plan.get("release_branch")
    _require(isinstance(branch, str) and RELEASE_BRANCH_PATTERN.fullmatch(branch) is not None,
             "release plan has no approved release branch")
    _require(isinstance(plan.get("approved_by"), str) and bool(plan["approved_by"].strip()),
             "release plan has no owner approval")
    _require(isinstance(plan.get("git_sha"), str) and SHA_PATTERN.fullmatch(plan["git_sha"]) is not None,
             "release plan git SHA is invalid")
    if head_sha is not None:
        _require(plan["git_sha"] == head_sha, "release plan SHA is not the checked-out commit (stale plan)")
    _require(plan.get("environment") in ALLOWED_ENVIRONMENTS, "release plan environment is invalid")
    stage = plan.get("stage")
    _require(stage in STAGES, "release plan stage is invalid")
    if stage == "production":
        _require(bool(str(plan.get("production_identity", "")).strip()), "production plan has no deployer identity")
        mode = approval_mode(branch, plan["approved_by"], str(plan.get("triggered_by", "")))
        _require(plan.get("approval_mode") == mode,
                 f"production plan approval_mode {plan.get('approval_mode')!r} is not {mode!r}")
    for key in ("kube_context", "image_manifest_path", "evidence_dir"):
        _require(isinstance(plan.get(key), str) and bool(plan[key].strip()), f"release plan {key} is required")
    planned = plan.get("units")
    _require(isinstance(planned, list) and bool(planned), "release plan has no deployable units")
    intent, baseline_id = plan.get("intent"), plan.get("rollback_baseline")
    _require((intent, "rollback_baseline" in plan) in {(NORMAL, False), (ROLLBACK, True)},
             f"release plan intent {intent!r} is neither {NORMAL} nor {ROLLBACK} with its baseline")
    baseline = None
    if intent == ROLLBACK:
        _require(isinstance(baseline_id, str) and BASELINE_ID.fullmatch(baseline_id) is not None,
                 f"{ROLLBACK_UNVERIFIED}: the plan's rollback_baseline is not a baseline id")
        baseline = (baseline_id, attested_rollback(units, branch, baseline_id, root))  # type: ignore[arg-type]
    available: dict[str, str] | None = None
    if manifest_path is not None:
        _require(manifest_path.is_file(), "release plan image manifest is missing")
        _require(manifest_sha256(manifest_path) == plan.get("image_manifest_sha256"),
                 "image manifest changed after the plan was built (stale plan)")
        available = manifest_images(json.loads(manifest_path.read_text(encoding="utf-8")), plan["git_sha"], baseline)
    names = []
    for item in planned:
        _require(isinstance(item, dict), "release plan units must be objects")
        name = item.get("name")
        _require(isinstance(name, str) and name in units.units, f"release unit {name} is unknown")
        unit = units.units[name]
        _require(unit.stage == stage, f"release unit {name} does not belong to stage {stage}")
        _require(unit.automation == "enabled", f"release unit {name} is not automated: {unit.blocked_reason}")
        recorded = {key: value for key, value in item.items() if key != "images"}
        _require(recorded == unit.to_plan(), f"release unit {name} no longer matches the release-unit catalog")
        images = item.get("images")
        _require(isinstance(images, dict) and set(images) == set(unit.images),
                 f"release unit {name} image set is invalid")
        for image, reference in images.items():
            _require(isinstance(reference, str) and DIGEST_PATTERN.fullmatch(reference) is not None,
                     f"release unit {name} image {image} is not an immutable digest")
            if available is not None:
                _require(available.get(image) == reference, f"release unit {name} image {image} is not the manifest digest")
            if baseline is not None:
                _require(baseline[1].get(image) == reference,
                         f"{ROLLBACK_UNVERIFIED}: release unit {name} image {image} is not the attested baseline image")
        names.append(name)
    try:
        group = units.group(branch)
        expected = units.ordered(group.units_for(stage))
    except ReleaseUnitError as error:
        raise ReleasePolicyError(str(error)) from error
    _require(names == expected, "release units are not the group's units in dependency order")
    executor = _executor_identity(units, branch, stage, str(plan.get("production_identity", "")),
                                  str(plan.get("kube_context", "")))
    _require(plan.get("executor") == executor, f"release plan executor {plan.get('executor')} is not the group's "
                                               f"executor {executor}")


def _load_object(path: Path, label: str) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ReleasePolicyError(f"cannot load {label} {path}: {error}") from error
    _require(isinstance(data, dict), f"{label} must be an object")
    return data


def request_from_file(path: Path) -> ReleaseRequest:
    data = _load_object(path, "release request")
    components = data.get("components")
    _require(isinstance(components, list) and all(isinstance(item, str) for item in components),
             "release request components must be a list of strings")
    data["components"] = tuple(components)
    try:
        return ReleaseRequest(**data)
    except TypeError as error:
        raise ReleasePolicyError(f"invalid release request fields: {error}") from error


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--catalog", type=Path, default=Path("jenkins/catalog/components.json"))
    parser.add_argument("--units", type=Path, default=Path("jenkins/catalog/release-units.json"))
    parser.add_argument("--root", type=Path, default=Path.cwd())
    subparsers = parser.add_subparsers(dest="command", required=True)
    images = subparsers.add_parser("images", help="print the images the request's release units need (JSON)")
    images.add_argument("--request", type=Path, required=True)
    images.add_argument("--output", type=Path, required=True)
    build = subparsers.add_parser("build")
    build.add_argument("--request", type=Path, required=True)
    build.add_argument("--image-manifest", type=Path, required=True)
    build.add_argument("--output", type=Path, required=True)
    verify = subparsers.add_parser("verify")
    verify.add_argument("--plan", type=Path, required=True)
    verify.add_argument("--head", default="", help="checked-out SHA the plan must match")
    executor = subparsers.add_parser("executor", help="print who executes the group's production stage")
    executor.add_argument("--branch", required=True)
    attested = subparsers.add_parser("baseline-manifest",
                                     help="write the image manifest of an attested baseline rollback request")
    attested.add_argument("--request", type=Path, required=True)
    attested.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    try:
        catalog = load_catalog(args.catalog)
        catalog.validate(args.root)
        units = load_release_units(args.units)
        units.validate(args.root, catalog)
        if args.command == "images":
            request = request_from_file(args.request)
            names = select_units(units, request, catalog)
            content = {"units": names, "images": required_images(units, names, request.branch)}
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(content, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        elif args.command == "executor":
            try:
                print(units.group(args.branch).executor)
            except ReleaseUnitError as error:
                raise ReleasePolicyError(str(error)) from error
        elif args.command == "baseline-manifest":
            request = request_from_file(args.request)
            select_units(units, request, catalog)  # the same request gates as the plan
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(baseline_manifest(units, request, args.root), indent=2, sort_keys=True)
                                   + "\n", encoding="utf-8")
        elif args.command == "build":
            request = request_from_file(args.request)
            manifest = _load_object(args.image_manifest, "image manifest")
            plan = build_release_plan(catalog, units, request, manifest, manifest_sha256(args.image_manifest),
                                      args.root)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        else:
            plan = _load_object(args.plan, "release plan")
            manifest = Path(plan["image_manifest_path"]) if isinstance(plan.get("image_manifest_path"), str) else None
            verify_release_plan(catalog, units, plan, head_sha=args.head or None,
                                manifest_path=(args.root / manifest) if manifest else None, root=args.root)
    except (ReleasePolicyError, CatalogError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
