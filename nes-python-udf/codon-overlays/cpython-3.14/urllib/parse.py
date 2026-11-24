# Codon overlay for CPython 3.14's urllib.parse (see ../../README.md). Each definition replaces the one of the same
# name in the module; other statements are appended to it.
#
# _fix_result_transcoding loops over a tuple of class pairs and sets a class attribute through the loop variables.
# A compiled loop variable cannot hold different classes, and Codon creates a class attribute only from an assignment
# at module level. The overlay makes the function a no-op and makes the same six assignments at module level.


def _fix_result_transcoding():
    pass


DefragResult._encoded_counterpart = DefragResultBytes
DefragResultBytes._decoded_counterpart = DefragResult
SplitResult._encoded_counterpart = SplitResultBytes
SplitResultBytes._decoded_counterpart = SplitResult
ParseResult._encoded_counterpart = ParseResultBytes
ParseResultBytes._decoded_counterpart = ParseResult
