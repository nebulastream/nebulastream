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

use crate::sql_args::OutputFormat;
use model::format::TextTable;
use nes_client::ResultTable;
use std::io::Write;

impl OutputFormat {
    pub(super) fn write(
        self,
        table: &ResultTable,
        mut out: impl Write,
        stdout_is_terminal: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Json => {
                if stdout_is_terminal {
                    serde_json::to_writer_pretty(&mut out, table)?;
                } else {
                    serde_json::to_writer(&mut out, table)?;
                }
                writeln!(out)?;
            }
            Self::Text => {
                let headers = table.columns.iter().map(|column| column.name.as_str());
                let text = TextTable::from_json(headers, &table.rows);
                writeln!(out, "{text}")?;
            }
        }
        out.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table() -> ResultTable {
        serde_json::from_value(json!({
            "command": "SHOW WORKERS",
            "columns": [{"name": "z"}, {"name": "a"}],
            "rows": [{"a": 7, "z": "x\ny"}]
        }))
        .unwrap()
    }

    #[test]
    fn text_uses_descriptor_order_even_without_rows() -> anyhow::Result<()> {
        let mut out = Vec::new();
        let mut result = table();
        OutputFormat::Text.write(&result, &mut out, true)?;
        result.rows.clear();
        OutputFormat::Text.write(&result, &mut out, false)?;
        assert_eq!(
            String::from_utf8(out)?,
            concat!(
                "+---+---+\n| z | a |\n+---+---+\n| x | 7 |\n| y |   |\n+---+---+\n",
                "+---+---+\n| z | a |\n+---+---+\n+---+---+\n"
            )
        );
        Ok(())
    }

    #[test]
    fn terminal_json_is_indented() -> anyhow::Result<()> {
        let mut out = Vec::new();
        let result = table();
        OutputFormat::Json.write(&result, &mut out, true)?;
        let text = String::from_utf8(out)?;
        assert!(text.contains("\n  \"columns\": ["));
        assert!(text.ends_with("}\n"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&text)?,
            json!(result)
        );
        Ok(())
    }

    #[test]
    fn redirected_json_writes_one_line_per_table() -> anyhow::Result<()> {
        let mut out = Vec::new();
        let result = table();
        OutputFormat::Json.write(&result, &mut out, false)?;
        OutputFormat::Json.write(&result, &mut out, false)?;
        let results = String::from_utf8(out)?
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(results, [json!(result), json!(result)]);
        Ok(())
    }
}
