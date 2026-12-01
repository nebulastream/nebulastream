# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""TCP server for edit-cycle.sh: prints everything the TCP sink sends, marking each connection."""

import socket
import sys

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("0.0.0.0", 5000))
server.listen()
while True:
    connection, _ = server.accept()
    print("== connection", flush=True)
    while data := connection.recv(65536):
        sys.stdout.write(data.decode(errors="replace"))
        sys.stdout.flush()
    print("== closed", flush=True)
