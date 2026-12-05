# E172 compile-time case: assign_window of the Kaggle query (kaggle_m4), the scalar UDF of steps 3-5; compiled, does not run for x != 7.
import kaggle_m4


def f(x):
    if x == 7:
        return kaggle_m4.assign_window(b"")
    return str(x)
