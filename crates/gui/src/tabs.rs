//! Multi-tab state for SQL editors and their associated query results.

use crate::results::QueryResults;

/// Independent query editor and result state for a single tab.
#[derive(Debug, Clone)]
pub struct QueryTab {
    /// Stable monotonic identifier used to route async worker results.
    pub id: usize,
    /// Short display title shown in the tab strip.
    pub title: String,
    /// Current SQL buffer in this tab.
    pub sql_input: String,
    /// Caret position in Unicode scalar values.
    pub cursor_char: usize,
    /// Active selection range in Unicode scalar values `(start, end)`, if non-empty.
    pub selection_chars: Option<(usize, usize)>,
    /// Most recent query results displayed for this tab.
    pub results: QueryResults,
    /// Currently selected display row index inside `results`.
    pub selected_row: Option<usize>,
    /// Currently selected column index inside `results` for cell copy/inspect.
    pub selected_col: Option<usize>,
    /// Horizontal column scroll offset inside `results`.
    pub results_h_scroll: usize,
    /// Client-side substring filter applied to `results`.
    pub results_filter: String,
    /// Table name when this tab is displaying a paginated table preview.
    pub preview_table: Option<String>,
    /// Zero-based page index for the active table preview.
    pub preview_page: usize,
    /// True when a subsequent page is available for the active table preview.
    pub has_more_rows: bool,
    /// Short status text for the last operation in this tab.
    pub status: String,
    /// Formatted elapsed duration or timing string for the last query in this tab.
    pub elapsed: String,
}

impl QueryTab {
    /// Creates an empty query tab with the given stable ID and title.
    #[must_use]
    pub fn new(id: usize, title: String) -> Self {
        Self {
            id,
            title,
            sql_input: String::new(),
            cursor_char: 0,
            selection_chars: None,
            results: QueryResults::default(),
            selected_row: None,
            selected_col: None,
            results_h_scroll: 0,
            results_filter: String::new(),
            preview_table: None,
            preview_page: 0,
            has_more_rows: false,
            status: String::new(),
            elapsed: String::new(),
        }
    }

    /// Resets results and status text without clearing the SQL buffer.
    pub fn clear_results(&mut self) {
        self.results = QueryResults::default();
        self.selected_row = None;
        self.selected_col = None;
        self.results_h_scroll = 0;
        self.results_filter.clear();
        self.preview_table = None;
        self.preview_page = 0;
        self.has_more_rows = false;
        self.status.clear();
        self.elapsed.clear();
    }
}

/// Ordered collection of [`QueryTab`] instances with one active tab.
#[derive(Debug)]
pub struct QueryTabs {
    tabs: Vec<QueryTab>,
    active: usize,
    next_id: usize,
}

impl Default for QueryTabs {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryTabs {
    /// Creates a tab manager initialized with a single `Query 1` tab.
    #[must_use]
    pub fn new() -> Self {
        Self {
            tabs: vec![QueryTab::new(1, "Query 1".to_string())],
            active: 0,
            next_id: 2,
        }
    }

    /// Returns the number of open tabs (always at least 1).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.tabs.len()
    }

    /// Returns the index of the currently active tab.
    #[must_use]
    pub const fn active_index(&self) -> usize {
        self.active
    }

    /// Returns a slice of all open tabs.
    #[must_use]
    pub fn as_slice(&self) -> &[QueryTab] {
        &self.tabs
    }

    /// Returns the currently active tab.
    #[must_use]
    pub fn active(&self) -> &QueryTab {
        &self.tabs[self.active]
    }

    /// Returns a mutable reference to the currently active tab.
    #[must_use]
    pub fn active_mut(&mut self) -> &mut QueryTab {
        &mut self.tabs[self.active]
    }

    /// Finds a tab by its stable identifier.
    #[must_use]
    pub fn find_mut_by_id(&mut self, id: usize) -> Option<&mut QueryTab> {
        self.tabs.iter_mut().find(|tab| tab.id == id)
    }

    /// Appends a new empty tab, activates it, and returns its stable ID.
    pub fn add(&mut self) -> usize {
        let id = self.next_id;
        self.next_id += 1;
        self.tabs.push(QueryTab::new(id, format!("Query {id}")));
        self.active = self.tabs.len() - 1;
        id
    }

    /// Switches to `index` if it is in bounds.
    pub const fn select(&mut self, index: usize) {
        if index < self.tabs.len() {
            self.active = index;
        }
    }

    /// Cycles forward to the next tab, wrapping around.
    pub const fn next(&mut self) {
        if self.tabs.len() > 1 {
            self.active = (self.active + 1) % self.tabs.len();
        }
    }

    /// Cycles backward to the previous tab, wrapping around.
    pub const fn prev(&mut self) {
        if self.tabs.len() > 1 {
            self.active = (self.active + self.tabs.len() - 1) % self.tabs.len();
        }
    }

    /// Closes the tab at `index`. When only one tab remains, clears its contents instead.
    pub fn close(&mut self, index: usize) {
        if index >= self.tabs.len() {
            return;
        }
        if self.tabs.len() == 1 {
            let tab = &mut self.tabs[0];
            tab.sql_input.clear();
            tab.cursor_char = 0;
            tab.selection_chars = None;
            tab.clear_results();
            return;
        }
        self.tabs.remove(index);
        if self.active >= self.tabs.len() {
            self.active = self.tabs.len() - 1;
        } else if index < self.active {
            self.active -= 1;
        }
    }

    /// Clears results across all open tabs (used when switching databases).
    pub fn clear_all_results(&mut self) {
        for tab in &mut self.tabs {
            tab.clear_results();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_select_cycle_and_close_tabs() {
        let mut tabs = QueryTabs::new();
        assert_eq!(tabs.len(), 1);
        assert_eq!(tabs.active().id, 1);

        let id2 = tabs.add();
        let id3 = tabs.add();
        assert_eq!(tabs.len(), 3);
        assert_eq!(tabs.active().id, id3);

        tabs.prev();
        assert_eq!(tabs.active().id, id2);
        tabs.next();
        assert_eq!(tabs.active().id, id3);
        tabs.next();
        assert_eq!(tabs.active().id, 1);

        tabs.select(1);
        tabs.close(1);
        assert_eq!(tabs.len(), 2);
        assert_eq!(tabs.active().id, id3);

        tabs.close(0);
        tabs.close(0);
        assert_eq!(tabs.len(), 1);
        assert!(tabs.active().sql_input.is_empty());
    }

    #[test]
    fn find_mut_by_id_routes_updates_to_origin_tab() {
        let mut tabs = QueryTabs::new();
        let id2 = tabs.add();
        tabs.select(0);

        if let Some(tab) = tabs.find_mut_by_id(id2) {
            tab.status = "4 rows".to_string();
        }
        assert!(tabs.active().status.is_empty());
        assert_eq!(tabs.as_slice()[1].status, "4 rows");
    }
}
