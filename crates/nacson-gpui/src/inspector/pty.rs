use std::mem::size_of;

use alacritty_terminal::Term;
use alacritty_terminal::event::VoidListener;
use alacritty_terminal::grid::{Dimensions, Row};
use alacritty_terminal::index::{Column, Line};
use alacritty_terminal::term::Config;
use alacritty_terminal::term::cell::{Cell, CellExtra, Flags};
use alacritty_terminal::vte::ansi::Processor;
use nacson_proto::PTY_RING_BUFFER_BYTES;

pub const PTY_MAX_MEMORY_BYTES: usize = PTY_RING_BUFFER_BYTES;

struct PtyDimensions {
    cols: usize,
    rows: usize,
}

impl Dimensions for PtyDimensions {
    fn total_lines(&self) -> usize {
        self.rows
    }

    fn screen_lines(&self) -> usize {
        self.rows
    }

    fn columns(&self) -> usize {
        self.cols
    }
}

fn row_memory_bytes(cols: usize) -> usize {
    size_of::<Row<Cell>>().saturating_add(cols.saturating_mul(size_of::<Cell>()))
}

fn scrolling_history_for_dims(cols: usize, rows: usize) -> usize {
    let row_bytes = row_memory_bytes(cols).max(1);
    let max_total_lines = PTY_MAX_MEMORY_BYTES / row_bytes;
    max_total_lines.saturating_sub(rows)
}

fn config_for_dims(cols: usize, rows: usize) -> Config {
    Config {
        scrolling_history: scrolling_history_for_dims(cols, rows),
        ..Config::default()
    }
}

pub struct TerminalGridAdapter {
    term: Term<VoidListener>,
    processor: Processor,
    cols: usize,
    rows: usize,
    max_scrolling_history: usize,
    frame_dirty: bool,
    pending_replenish_bytes: usize,
    total_replenished_bytes: u64,
}

impl TerminalGridAdapter {
    pub fn new(cols: usize, rows: usize) -> Self {
        let cols = cols.max(1);
        let rows = rows.max(1);
        let config = config_for_dims(cols, rows);
        let max_scrolling_history = config.scrolling_history;
        let dims = PtyDimensions { cols, rows };
        let term = Term::new(config, &dims, VoidListener);

        Self {
            term,
            processor: Processor::new(),
            cols,
            rows,
            max_scrolling_history,
            frame_dirty: false,
            pending_replenish_bytes: 0,
            total_replenished_bytes: 0,
        }
    }

    pub fn cols(&self) -> usize {
        self.cols
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn history_lines(&self) -> usize {
        self.term.grid().history_size()
    }

    pub fn max_scrolling_history(&self) -> usize {
        self.max_scrolling_history
    }

    pub fn is_frame_dirty(&self) -> bool {
        self.frame_dirty
    }

    pub fn pending_replenish_bytes(&self) -> usize {
        self.pending_replenish_bytes
    }

    pub fn total_replenished_bytes(&self) -> u64 {
        self.total_replenished_bytes
    }

    pub fn feed_bytes(&mut self, chunk: &[u8]) -> bool {
        if chunk.is_empty() {
            return false;
        }
        self.processor.advance(&mut self.term, chunk);
        self.pending_replenish_bytes = self.pending_replenish_bytes.saturating_add(chunk.len());
        let became_dirty = !self.frame_dirty;
        self.frame_dirty = true;
        became_dirty
    }

    pub fn mark_frame_painted(&mut self) -> usize {
        self.pending_replenish_bytes
    }

    pub fn complete_rendered_frame(&mut self, painted_bytes: usize) -> (usize, bool) {
        let drained = painted_bytes.min(self.pending_replenish_bytes);
        self.pending_replenish_bytes -= drained;
        self.total_replenished_bytes = self.total_replenished_bytes.saturating_add(drained as u64);
        let has_remaining = self.pending_replenish_bytes > 0;
        self.frame_dirty = has_remaining;
        (drained, has_remaining)
    }

    pub fn complete_frame_render(&mut self) -> usize {
        let all = self.pending_replenish_bytes;
        self.complete_rendered_frame(all).0
    }

    pub fn scrollback_bytes_estimate(&self) -> usize {
        let grid = self.term.grid();
        let total_lines = grid.history_size().saturating_add(grid.screen_lines());
        let base = total_lines.saturating_mul(row_memory_bytes(grid.columns()));
        let mut extra_bytes: usize = 0;
        let start = -(grid.history_size() as i32);
        let end = grid.screen_lines() as i32;
        for line_idx in start..end {
            let row = &grid[Line(line_idx)];
            for col_idx in 0..grid.columns() {
                let cell = &row[Column(col_idx)];
                if cell.extra.is_some() {
                    extra_bytes = extra_bytes.saturating_add(size_of::<CellExtra>());
                    if let Some(zw) = cell.zerowidth() {
                        extra_bytes =
                            extra_bytes.saturating_add(zw.len().saturating_mul(size_of::<char>()));
                    }
                }
            }
        }
        base.saturating_add(extra_bytes)
    }

    pub fn visible_lines(&self) -> Vec<String> {
        let grid = self.term.grid();
        let cols = grid.columns();
        let rows = grid.screen_lines();
        let display_offset = grid.display_offset() as i32;
        let mut lines = Vec::with_capacity(rows);

        for row_idx in 0..rows {
            let row = &grid[Line(row_idx as i32 - display_offset)];
            let mut text = String::with_capacity(cols);
            for col_idx in 0..cols {
                let cell = &row[Column(col_idx)];
                if cell
                    .flags
                    .intersects(Flags::WIDE_CHAR_SPACER | Flags::LEADING_WIDE_CHAR_SPACER)
                {
                    continue;
                }
                text.push(cell.c);
            }
            while text.ends_with(' ') {
                text.pop();
            }
            lines.push(text);
        }

        lines
    }

    pub fn cursor_position(&self) -> (usize, usize) {
        let point = self.term.grid().cursor.point;
        (point.column.0, point.line.0.max(0) as usize)
    }

    pub fn resize(&mut self, cols: usize, rows: usize) {
        let cols = cols.max(1);
        let rows = rows.max(1);
        if cols == self.cols && rows == self.rows {
            return;
        }
        let config = config_for_dims(cols, rows);
        let max_scrolling_history = config.scrolling_history;
        let shrinking_history = max_scrolling_history < self.max_scrolling_history;
        let dims = PtyDimensions { cols, rows };

        // alacritty_terminal 0.26 Term::set_options calls Grid::update_history synchronously before Term::resize allocates new rows.
        if shrinking_history {
            self.term.set_options(config);
            self.term.resize(dims);
        } else {
            self.term.resize(dims);
            self.term.set_options(config);
        }

        self.cols = cols;
        self.rows = rows;
        self.max_scrolling_history = max_scrolling_history;
        self.frame_dirty = true;
    }
}
