"""Shared code for the Phase 3 transit analytics services.

Every service image copies this package, so the simulator, the stream
processor, the API and the alert dispatcher agree on one route network,
one event schema and one set of delay rules.
"""
