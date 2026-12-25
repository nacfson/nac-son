mod diff;
mod pty;
mod rows;
mod view;

#[cfg(test)]
mod tests;

pub use diff::{
    AlignedDiffRow, DiffFileViewState, DiffLayoutMode, DiffRowKind, InspectorController,
    InspectorNotice, ParsedDiffHunk, align_hunk_lines, format_byte_size, normalize_diff_path,
    order_diff_files, parse_diff_hunks, parse_hunk_header,
};
pub use pty::{PTY_MAX_MEMORY_BYTES, TerminalGridAdapter};
pub use view::{
    HermesStatus, INSPECTOR_BADGE_FONT_PX, INSPECTOR_BODY_FONT_PX, INSPECTOR_CODE_FONT_PX,
    INSPECTOR_FILE_LIST_WIDTH_PX, INSPECTOR_HEADER_FONT_PX, InspectorChromeTokens, InspectorEvent,
    InspectorTab, InspectorView, MAX_RENDERED_DIFF_ROWS_STEP,
};
