"""GSB storage gateway + node fleet simulation.

Package layout
--------------
gsb.protocol   shared constants, validation, hashing and JSON HTTP helpers
gateway        authoritative storage gateway (volume + delegation leases)
nodes          node-side fleet simulator (nodes 0..3 caches + reclaim callbacks)
"""

__version__ = "1.0.0"
