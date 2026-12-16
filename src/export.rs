//! Table export to CSV and XLSX, matching the Python app (CSV is UTF-8 with a
//! BOM so Excel opens it cleanly; XLSX via rust_xlsxwriter with auto-sized
//! columns). Each opens a native save dialog.

use std::path::PathBuf;

#[derive(Clone, Copy)]
pub enum Format {
    Csv,
    Xlsx,
}

/// Save `rows` (with a header row) in `fmt`, prompting for a path. Returns the
/// chosen path on success, None if the user cancelled, or an error message.
pub fn save_table(
    headers: &[&str],
    rows: &[Vec<String>],
    default_stem: &str,
    fmt: Format,
) -> Result<Option<PathBuf>, String> {
    let (ext, filter_name) = match fmt {
        Format::Csv => ("csv", "CSV"),
        Format::Xlsx => ("xlsx", "Excel"),
    };
    let Some(path) = rfd::FileDialog::new()
        .add_filter(filter_name, &[ext])
        .set_file_name(format!("{default_stem}.{ext}"))
        .save_file()
    else {
        return Ok(None);
    };

    match fmt {
        Format::Csv => write_csv(&path, headers, rows).map_err(|e| e.to_string())?,
        Format::Xlsx => write_xlsx(&path, headers, rows).map_err(|e| e.to_string())?,
    }
    Ok(Some(path))
}

fn write_csv(path: &PathBuf, headers: &[&str], rows: &[Vec<String>]) -> std::io::Result<()> {
    let mut out = String::from("\u{feff}"); // BOM for Excel
    out.push_str(&headers.iter().map(|h| csv_field(h)).collect::<Vec<_>>().join(","));
    out.push_str("\r\n");
    for row in rows {
        out.push_str(&row.iter().map(|c| csv_field(c)).collect::<Vec<_>>().join(","));
        out.push_str("\r\n");
    }
    std::fs::write(path, out)
}

/// Quote a CSV field if it contains a comma, quote, or newline (doubling quotes).
fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn write_xlsx(path: &PathBuf, headers: &[&str], rows: &[Vec<String>]) -> Result<(), String> {
    use rust_xlsxwriter::{Format as XFmt, Workbook};
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    let bold = XFmt::new().set_bold();

    for (c, h) in headers.iter().enumerate() {
        ws.write_string_with_format(0, c as u16, *h, &bold).map_err(|e| e.to_string())?;
    }
    for (r, row) in rows.iter().enumerate() {
        for (c, val) in row.iter().enumerate() {
            ws.write_string(r as u32 + 1, c as u16, val).map_err(|e| e.to_string())?;
        }
    }
    // Auto-fit column widths (cheap approximation: longest cell per column).
    for (c, h) in headers.iter().enumerate() {
        let w = rows.iter().map(|r| r.get(c).map(|s| s.len()).unwrap_or(0)).fold(h.len(), usize::max);
        let _ = ws.set_column_width(c as u16, (w as f64 + 2.0).clamp(8.0, 60.0));
    }
    wb.save(path).map_err(|e| e.to_string())
}
