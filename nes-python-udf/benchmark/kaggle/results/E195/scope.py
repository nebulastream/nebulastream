# gdb script: switch perf recording on only while codon::ir::transform::PassManager::run runs, and log the start and end
# of each pass and analysis (runPass / runAnalysis, with its key) on CLOCK_MONOTONIC, so samples can be assigned by time.
# perf runs with -D -1 --control fifo:$PERF_CTL,$PERF_ACK; this writes "enable"/"disable" into that FIFO.
import gdb, os, time
ctl, ack = os.environ["PERF_CTL"], os.environ["PERF_ACK"]
log = open(os.environ["SCOPE_LOG"], "w")
now = lambda: time.clock_gettime(time.CLOCK_MONOTONIC)
def perf(command):
    with open(ctl, "w") as f: f.write(command + "\n")
    with open(ack) as f: f.readline()
    log.write(f"{now():.6f} {command}\n"); log.flush()
class Done(gdb.FinishBreakpoint):
    def __init__(self, frame, what):
        super().__init__(frame, internal=True); self.what = what
    def stop(self):
        if self.what == "run": perf("disable")
        else: log.write(f"{now():.6f} end {self.what}\n")
        return False
    def out_of_scope(self):
        if self.what == "run": perf("disable")
class Run(gdb.Breakpoint):
    def stop(self):
        Done(gdb.newest_frame(), "run"); perf("enable"); return False
class Step(gdb.Breakpoint):
    def stop(self):
        # No debug information in the Codon library: at the exact entry, rdx holds the third argument (const std::string& key);
        # libstdc++ std::string = {char* data, size_t length, ...}.
        address = int(gdb.parse_and_eval("$rdx"))
        inferior = gdb.selected_inferior()
        data = int.from_bytes(inferior.read_memory(address, 8).tobytes(), "little")
        length = int.from_bytes(inferior.read_memory(address + 8, 8).tobytes(), "little")
        name = inferior.read_memory(data, length).tobytes().decode()
        log.write(f"{now():.6f} begin {name}\n"); Done(gdb.newest_frame(), name); return False
gdb.execute("set pagination off")
gdb.execute("set breakpoint pending on")
gdb.execute("handle SIGUSR1 SIGUSR2 SIGPIPE nostop noprint pass")
Run("codon::ir::transform::PassManager::run")
Step("*'codon::ir::transform::PassManager::runPass(codon::ir::Module*, std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char> > const&)'")
Step("*'codon::ir::transform::PassManager::runAnalysis(codon::ir::Module*, std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char> > const&)'")
gdb.execute("run")
