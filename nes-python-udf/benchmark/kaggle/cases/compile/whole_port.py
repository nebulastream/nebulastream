# E172 compile-time case: the whole port of steps 3-5 (kaggle_frames.run_recording); the call is compiled but does not run for x != 7.
import kaggle_frames


def f(x):
    if x == 7:
        return kaggle_frames.run_recording(b"", "Endzone")
    return str(x)
