"""Pointwise ops orchestrator.

Inventory + probe driven rotation of a test configuration across scoped
service instances.  Delivery (command ACK) is never treated as effect:
every transition is reconciled against what probes report as actually
loaded / healthy / in-maintenance.
"""

__version__ = "1.0.0"
