"""Benchmark: checks evaluated in the write path (push) vs a polling evaluator (poll).

Data time is virtual: the workload advances a simulated clock and nothing
sleeps. What is measured is the wall and CPU time the code spends on that
data; latency is data-time delay plus measured processing time.
"""
