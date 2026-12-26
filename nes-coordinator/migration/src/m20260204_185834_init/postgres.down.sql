--  Licensed under the Apache License, Version 2.0 (the "License");
--  you may not use this file except in compliance with the License.
--  You may obtain a copy of the License at
--
--      https://www.apache.org/licenses/LICENSE-2.0
--
--  Unless required by applicable law or agreed to in writing, software
--  distributed under the License is distributed on an "AS IS" BASIS,
--  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
--  See the License for the specific language governing permissions and
--  limitations under the License.

DROP TRIGGER IF EXISTS delete_dropped_query_on_termination ON "query";
DROP FUNCTION IF EXISTS delete_dropped_query_on_termination_fn();

DROP TRIGGER IF EXISTS cascade_worker_removed_to_query_fragments ON "worker";
DROP FUNCTION IF EXISTS cascade_worker_removed_to_query_fragments_fn();

DROP TRIGGER IF EXISTS cascade_query_failed_to_query_fragments ON "query";
DROP FUNCTION IF EXISTS cascade_query_failed_to_query_fragments_fn();

DROP TRIGGER IF EXISTS derive_query_state_on_query_fragment_update ON "query_fragment";
DROP FUNCTION IF EXISTS derive_query_state_on_query_fragment_update_fn();

DROP TRIGGER IF EXISTS validate_query_fragment_state_transition ON "query_fragment";
DROP FUNCTION IF EXISTS validate_query_fragment_state_transition_fn();
