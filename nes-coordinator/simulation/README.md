# Coordinator Simulation Tests

The simulation tests check that the coordinator and the workers reach the expected state while workers and queries change over time.  
They create repeatable scenarios that include normal operation and disruptions such as worker failures and network problems.  
They do not check query results.

The files in `tests/simulation/configs` define the scenarios.  
The tests run only with the madsim cfg:

```sh
RUSTFLAGS="--cfg madsim --cfg tokio_unstable" cargo test -p simulation --test simulation
```

A failed run prints the command that repeats it with the same seed.
