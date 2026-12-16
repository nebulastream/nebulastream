/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

import java.nio.file.Path;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;

/**
 * Plain GraalPy: runs a Python script as __main__ in a GraalPy context of the polyglot API, without Babelfish. It uses
 * the jars of Babelfish's class path (GraalPy, Truffle and the Truffle runtime of the same version), so that the only
 * difference to Babelfish is Babelfish itself: its query engine, its records and its Text type.
 *
 * Usage (Java source-file mode, class path from Babelfish's benchmark/target/classpath.txt):
 *     java -cp CLASSPATH GraalPyMain.java SCRIPT [ARGS...]
 * The exit status is the script's (SystemExit), 1 for an uncaught exception.
 */
public class GraalPyMain {
    public static void main(String[] args) {
        String script = Path.of(args[0]).toAbsolutePath().toString();
        String[] arguments = new String[args.length];
        arguments[0] = script;
        System.arraycopy(args, 1, arguments, 1, args.length - 1);
        try (Context context = Context.newBuilder("python").allowAllAccess(true).arguments("python", arguments)
                .option("python.ForceImportSite", "true").build()) {
            // SystemExit leaves run_path as a guest exception, not as an exit of the context: map it here
            Value run = context.eval("python", """
                    def __graalpy_main(path):
                        import runpy, sys, traceback
                        try:
                            runpy.run_path(path, run_name="__main__")
                        except SystemExit as exit:
                            code = exit.code
                            if code is None:
                                return 0
                            if isinstance(code, int):
                                return code
                            print(code, file=sys.stderr)
                            return 1
                        except BaseException:
                            traceback.print_exc()
                            return 1
                        finally:
                            sys.stdout.flush()
                            sys.stderr.flush()
                        return 0
                    __graalpy_main
                    """);
            System.exit(run.execute(script).asInt());
        } catch (PolyglotException error) {
            if (error.isExit()) {
                System.exit(error.getExitStatus());
            }
            System.err.println(error.getMessage());
            System.exit(1);
        }
    }
}
