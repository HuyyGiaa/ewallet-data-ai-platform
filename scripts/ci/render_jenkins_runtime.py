"""Render the Jenkins manifest with the controller image (by digest) and its Google service account."""

from __future__ import annotations

import argparse
from pathlib import Path
import re

IMAGE = re.compile(r"^[a-z0-9][a-z0-9._/-]*@sha256:[0-9a-f]{64}$")
GSA = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]@[a-z][a-z0-9-]{4,28}[a-z0-9]\.iam\.gserviceaccount\.com$")


def render(template: str, values: dict[str, str]) -> str:
    for token, pattern in {"__JENKINS_CONTROLLER_IMAGE__": IMAGE, "__JENKINS_GSA__": GSA}.items():
        if not pattern.fullmatch(values[token]):
            raise ValueError(f"invalid Jenkins runtime value for {token}")
        if token not in template:
            raise ValueError(f"missing Jenkins runtime token {token}")
        template = template.replace(token, values[token])
    if re.search(r"__[A-Z0-9_]+__", template):
        raise ValueError("unresolved Jenkins runtime template token")
    return template


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--template", type=Path, default=Path("infra/kubernetes/jenkins/jenkins.yaml"))
    parser.add_argument("--controller-image", required=True)
    parser.add_argument("--jenkins-gsa", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    content = render(args.template.read_text(encoding="utf-8"),
                     {"__JENKINS_CONTROLLER_IMAGE__": args.controller_image, "__JENKINS_GSA__": args.jenkins_gsa})
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(content, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
