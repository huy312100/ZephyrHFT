"""Scripts package: entry points for capture, replay, backtest, live trading,
readiness gating, and operational tooling.

Modules in this directory bootstrap ``sys.path`` before importing the
``python_analytics`` package so they run from a clean checkout; that is exactly
what flake8's E402 exemption for ``scripts/*`` covers.
"""