"""A/B Testing V2 core shared by the ML, LLM and Agent experiments (AB-2).

AB-2.1 holds only pure Python: the lifecycle state machine (``state``), the typed experiment policy
(``policy``) and the gate evaluator (``evaluate``). Persistence (AB-2.2), the controller tick (AB-2.3)
and executors (AB-2.4, AB-3/4/5) build on these interfaces; nothing here touches a database, a cluster
or the network.
"""
