//! Cursors: opaque, bound to the catalog generation and to the request they continue
//! (`operations.toml`: a cursor from another generation is `stale_cursor`).

use super::{Params, Server};
use reg_core::{hex, sha256_hex};

use crate::{Code, Error};

/// The cursor context of a request: every parameter but the cursors and `limit`, sorted
/// by name, as `name=<hex of the value>` joined by `&`, then `extra` (what else makes
/// the request's pages distinct: search's origin). Hex, because a free-text value may
/// hold `&` or `=`, which would let two requests share a context.
fn context(params: &Params, extra: &str) -> String {
    let context = params
        .values
        .iter()
        .filter(|(name, _)| **name != "limit" && !params.cursors.contains(*name))
        .flat_map(|(name, values)| {
            values
                .iter()
                .map(move |value| format!("{name}={}", hex(value.as_bytes())))
        })
        .collect::<Vec<_>>()
        .join("&");
    format!("{context}{extra}")
}

/// The offset and position of the request's cursor parameter `name` (offset 1 to
/// `depth`), `None` on the first page.
///
/// # Errors
///
/// [`decode`]'s.
pub(super) fn start(
    server: &Server,
    params: &Params,
    name: &str,
    extra: &str,
    depth: usize,
) -> Result<Option<(usize, String)>, Error> {
    params
        .get(name)
        .map(|token| {
            decode(
                token,
                server.catalog.generation(),
                &context(params, extra),
                depth,
            )
        })
        .transpose()
}

/// Whether the request's cursor parameter `name`, when sent, is of this generation: the
/// check an operation makes before it resolves the ref the cursor continues, so a
/// cursor whose entity a later generation dropped is `stale_cursor`, not `not_found`.
///
/// # Errors
///
/// `stale_cursor`, or `invalid_cursor` for one that does not decode.
pub(super) fn fresh(server: &Server, params: &Params, name: &str) -> Result<(), Error> {
    params.get(name).map_or(Ok(()), |token| {
        issued(token, server.catalog.generation()).map(|_| ())
    })
}

/// The cursor for the page that starts at `offset` after the row at `position`.
pub(super) fn token(
    server: &Server,
    params: &Params,
    extra: &str,
    offset: usize,
    position: &str,
) -> String {
    encode(
        server.catalog.generation(),
        &context(params, extra),
        offset,
        position,
    )
}

/// The page tail: a fetch of `take` rows plus one that came back longer than `take`
/// has a next page. `rows` is cut to `take`, and `after` makes the cursor from the last
/// row kept (`None` there, or when `rows` was not longer, is no next page).
pub(super) fn next<T>(
    rows: &mut Vec<T>,
    take: usize,
    after: impl FnOnce(&T) -> Option<String>,
) -> Option<String> {
    if rows.len() <= take {
        return None;
    }
    rows.truncate(take);
    rows.last().and_then(after)
}

/// An offset-paged list: its page size and the offset its cursor continues from.
/// Without `limit` it lists the rest: `show` of a register names every variable then, as
/// the SPA reads it, and of a classification none.
pub(super) struct Paging {
    pub limit: Option<usize>,
    pub offset: usize,
    /// What the cursors add to their request context ([`context`]).
    pub extra: &'static str,
}

impl Paging {
    /// The page of `items` and the cursor of the next one.
    pub(super) fn page<T>(
        &self,
        server: &Server,
        params: &Params,
        items: Vec<T>,
    ) -> (Vec<T>, Option<String>) {
        let rest = items.into_iter().skip(self.offset);
        let Some(limit) = self.limit else {
            return (rest.collect(), None);
        };
        let mut page: Vec<_> = rest.take(limit + 1).collect();
        let next_cursor = next(&mut page, limit, |_| {
            Some(token(server, params, self.extra, self.offset + limit, ""))
        });
        (page, next_cursor)
    }
}

#[must_use]
pub fn invalid(message: &str) -> Error {
    Error::new(Code::InvalidCursor, message, vec![])
}

/// A cursor is the hex of `generation.context.offset.position`: the generation it
/// was issued on, the request it continues (the SHA-256 of `context`: fixed-size, so
/// a request naming 200 variables keeps a short cursor, and free of `.`), where the
/// next page starts and the position of the row before it (last, so it may hold a
/// `.`).
#[must_use]
fn encode(generation: &str, context: &str, offset: usize, position: &str) -> String {
    hex(format!("{generation}.{}.{offset}.{position}", sha256_hex(context)).as_bytes())
}

/// The cursor's offset (1 to `depth`) and position.
///
/// # Errors
///
/// `stale_cursor` for another generation's cursor; `invalid_cursor` for one that
/// does not decode, continues another request or passes the depth.
fn decode(
    cursor: &str,
    generation: &str,
    context: &str,
    depth: usize,
) -> Result<(usize, String), Error> {
    let (issued_for, offset, after) = issued(cursor, generation)?;
    if issued_for != sha256_hex(context) {
        return Err(invalid("Cursor was issued for other parameters."));
    }
    let offset = offset
        .parse()
        .ok()
        .filter(|o| (1..=depth).contains(o))
        .ok_or_else(|| invalid("Cursor is malformed."))?;
    Ok((offset, after))
}

/// The cursor's request hash, offset and position, once its generation is `generation`.
fn issued(cursor: &str, generation: &str) -> Result<(String, String, String), Error> {
    let malformed = || invalid("Cursor is malformed.");
    let bytes = (0..cursor.len())
        .step_by(2)
        .map(|i| {
            cursor
                .get(i..i + 2)
                .and_then(|b| u8::from_str_radix(b, 16).ok())
        })
        .collect::<Option<Vec<u8>>>()
        .ok_or_else(malformed)?;
    let text = String::from_utf8(bytes).map_err(|_| malformed())?;
    let mut parts = text.splitn(4, '.');
    let (Some(issued), Some(issued_for), Some(offset), Some(after)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(malformed());
    };
    if issued != generation {
        return Err(Error::new(
            Code::StaleCursor,
            "The catalog changed since this cursor was issued.",
            vec![generation.into()],
        ));
    }
    Ok((issued_for.to_owned(), offset.to_owned(), after.to_owned()))
}
