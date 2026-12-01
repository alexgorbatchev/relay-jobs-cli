//! Bordered tables whose long cells wrap within their column.

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wrap {
    /// Fills each line, breaking words anywhere.
    Hard,
    /// Moves a word that does not fit to the next line.
    Soft,
}

pub struct Column {
    title: &'static str,
    limit: Option<(usize, Wrap)>,
}

impl Column {
    pub fn new(title: &'static str) -> Self {
        Self { title, limit: None }
    }

    pub fn limited(title: &'static str, width: usize, wrap: Wrap) -> Self {
        Self {
            title,
            limit: Some((width, wrap)),
        }
    }
}

pub fn render<const N: usize>(
    columns: [Column; N],
    rows: impl Iterator<Item = [String; N]>,
) -> String {
    let rows: Vec<[String; N]> = rows
        .map(|row| row.map(|cell| cell.replace('\t', "    ").replace("\r\n", "\n")))
        .collect();
    let header = std::array::from_fn(|index| vec![columns[index].title.to_owned()]);
    let wrapped: Vec<[Vec<String>; N]> = rows
        .iter()
        .map(|row| std::array::from_fn(|index| lines(&row[index], columns[index].limit)))
        .collect();
    // A cell that wraps makes its column as wide as its limit.
    let widths: [usize; N] = std::array::from_fn(|index| {
        let limit = columns[index].limit.map_or(usize::MAX, |(width, _)| width);
        let whole = rows
            .iter()
            .flat_map(|row| row[index].split('\n'))
            .map(|line| line.width().min(limit));
        std::iter::once(&header)
            .chain(&wrapped)
            .flat_map(|row| &row[index])
            .map(|line| line.width())
            .chain(whole)
            .max()
            .unwrap_or_default()
    });
    let rule = |left: &str, middle: &str, right: &str| {
        let cells: Vec<_> = widths.iter().map(|width| "─".repeat(width + 2)).collect();
        format!("{left}{}{right}\n", cells.join(middle))
    };
    let mut out = rule("┌", "┬", "┐");
    out.push_str(&body(&header, &widths));
    out.push_str(&rule("├", "┼", "┤"));
    for row in &wrapped {
        out.push_str(&body(row, &widths));
    }
    out.push_str(&rule("└", "┴", "┘"));
    out
}

fn body<const N: usize>(row: &[Vec<String>; N], widths: &[usize; N]) -> String {
    let height = row.iter().map(Vec::len).max().unwrap_or_default();
    let mut out = String::new();
    for index in 0..height {
        for (cell, width) in row.iter().zip(widths) {
            let line = cell.get(index).map_or("", String::as_str);
            let padding = " ".repeat(width - line.width());
            out.push_str(&format!("│ {line}{padding} "));
        }
        out.push_str("│\n");
    }
    out
}

fn lines(text: &str, limit: Option<(usize, Wrap)>) -> Vec<String> {
    let wrapped = match limit {
        Some((width, wrap)) if text.width() > width => match wrap {
            Wrap::Hard => text
                .split('\n')
                .map(|line| fill(line, width, Wrap::Hard))
                .collect::<Vec<_>>()
                .join("\n"),
            Wrap::Soft => text
                .split("\n\n")
                .map(|paragraph| fill(paragraph, width, Wrap::Soft))
                .collect::<Vec<_>>()
                .join("\n\n"),
        },
        _ => text.to_owned(),
    };
    wrapped
        .split('\n')
        .map(|line| line.trim_end().to_owned())
        .collect()
}

fn fill(text: &str, width: usize, wrap: Wrap) -> String {
    let mut out = String::new();
    let mut used = 0;
    for word in text.split_whitespace() {
        let length = word.width();
        let space = usize::from(used > 0);
        if used + space + length <= width {
            out.push_str(&" ".repeat(space));
            out.push_str(word);
            used += space + length;
            continue;
        }
        if wrap == Wrap::Soft && used > 0 {
            out.push('\n');
            used = 0;
        } else if used > 0 && used < width {
            out.push(' ');
            used += 1;
        }
        if wrap == Wrap::Soft && length <= width {
            out.push_str(word);
            used = length;
            continue;
        }
        for c in word.chars() {
            if used >= width {
                out.push('\n');
                used = 0;
            }
            out.push(c);
            used += c.width().unwrap_or_default();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_wrap_by_word_or_by_character() {
        assert_eq!(
            lines("aaa bbb ccc", Some((7, Wrap::Soft))),
            ["aaa bbb", "ccc"]
        );
        assert_eq!(
            lines("aa bbbbbbbb", Some((4, Wrap::Soft))),
            ["aa", "bbbb", "bbbb"]
        );
        assert_eq!(
            lines("aa bbbbbbbb", Some((4, Wrap::Hard))),
            ["aa b", "bbbb", "bbb"]
        );
        assert_eq!(
            lines("one\n\ntwo three", Some((5, Wrap::Soft))),
            ["one", "", "two", "three"]
        );
        assert_eq!(lines("abcdefgh", Some((4, Wrap::Hard))), ["abcd", "efgh"]);
        assert_eq!(lines("fits", Some((4, Wrap::Hard))), ["fits"]);
        assert_eq!(lines("four five", Some((4, Wrap::Hard))), ["four", "five"]);
    }

    #[test]
    fn tabs_become_spaces_and_wrapped_columns_fill_their_limit() {
        let column = || [Column::limited("A", 6, Wrap::Soft)];
        let render = |text: &str| render(column(), [[text.to_owned()]].into_iter());
        assert!(render("a\tb").contains("│ a    b │\n"));
        assert!(render("aaaa bbbb").contains("│ aaaa   │\n│ bbbb   │\n"));
    }

    #[test]
    fn rows_grow_to_their_tallest_cell() {
        let text = render(
            [Column::new("A"), Column::limited("B", 3, Wrap::Hard)],
            [["x".to_owned(), "abcdef".to_owned()]].into_iter(),
        );
        assert_eq!(
            text,
            "┌───┬─────┐\n│ A │ B   │\n├───┼─────┤\n│ x │ abc │\n│   │ def │\n└───┴─────┘\n"
        );
    }
}
