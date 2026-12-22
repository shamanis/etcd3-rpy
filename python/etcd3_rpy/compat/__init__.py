"""Compatibility shims for the clients this library replaces.

Each shim lives in a package named after the old project, never after
its import name: the import name ``etcd3`` belongs to the old clients
themselves, which keep working side by side with this library.
"""
