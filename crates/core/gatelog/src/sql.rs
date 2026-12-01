use std::sync::Arc;

use nanocode_durability_core::{
    Migration, Settle, Sql, SqlAccess, SqlDialect, SqlRow, SqlStatement, StoreError, StoreFuture,
    migrate_format,
};

use crate::formats::FAMILY;
use crate::store::{
    ChunkKey, ChunkSink, GateError, GateStore, Head, LiveSink, Resolution, Session, Tip, check,
    resolve,
};
use crate::wire::{Encoded, HASH_BYTES, Hash, Kind};

const SCHEMA_PG: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS mws_head (session BIGINT PRIMARY KEY, epoch BIGINT NOT NULL, last BIGINT NOT NULL, root BIGINT NOT NULL, root_day INTEGER NOT NULL, checksum BIGINT NOT NULL, id TEXT NOT NULL) WITH (fillfactor = 60)",
    "CREATE TABLE IF NOT EXISTS mws_gate (session BIGINT NOT NULL, seq BIGINT NOT NULL, day INTEGER NOT NULL, body BYTEA NOT NULL, PRIMARY KEY (session, seq, day)) PARTITION BY RANGE (day)",
    "ALTER TABLE mws_gate ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_chunk (session BIGINT NOT NULL, seq BIGINT NOT NULL, ord INTEGER NOT NULL, day INTEGER NOT NULL, hash BYTEA NOT NULL, body BYTEA NOT NULL, PRIMARY KEY (session, seq, ord, day)) PARTITION BY RANGE (day)",
    "ALTER TABLE mws_chunk ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_template (digest BYTEA PRIMARY KEY, body BYTEA NOT NULL)",
    "ALTER TABLE mws_template ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE OR REPLACE FUNCTION mws_days(first integer, count integer) RETURNS integer LANGUAGE plpgsql AS $days$ BEGIN FOR d IN first..first + count - 1 LOOP EXECUTE format('CREATE TABLE IF NOT EXISTS mws_gate_d%s PARTITION OF mws_gate FOR VALUES FROM (%s) TO (%s)', d, d, d + 1); EXECUTE format('CREATE TABLE IF NOT EXISTS mws_chunk_d%s PARTITION OF mws_chunk FOR VALUES FROM (%s) TO (%s)', d, d, d + 1); END LOOP; RETURN count; END $days$",
    "CREATE OR REPLACE FUNCTION mws_retire(before integer) RETURNS integer LANGUAGE plpgsql AS $retire$ DECLARE dropped integer := 0; part record; BEGIN IF EXISTS (SELECT 1 FROM mws_head WHERE root_day < before) THEN RAISE EXCEPTION 'mws_retire: % sessions still read gates before day %', (SELECT count(*) FROM mws_head WHERE root_day < before), before; END IF; FOR part IN SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent IN ('mws_gate'::regclass, 'mws_chunk'::regclass) AND CAST(substring(c.relname FROM '_d([0-9]+)$') AS integer) < before LOOP EXECUTE format('DROP TABLE %I', part.relname); dropped := dropped + 1; END LOOP; RETURN dropped; END $retire$",
];

const MIGRATIONS: [Migration; 1] = [Migration {
    statements: [&[], SCHEMA_PG],
    adopt: None,
}];

const DAYS: &str = "SELECT CAST(mws_days(CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer), CAST($1::text AS integer)) AS TEXT)";

const CLAIM: &str = "INSERT INTO mws_head (session, epoch, last, root, root_day, checksum, id) VALUES (CAST($1::text AS BIGINT), 1, 0, 0, CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer), 0, $2::text) ON CONFLICT (session) DO UPDATE SET epoch = mws_head.epoch + 1 WHERE mws_head.id = excluded.id RETURNING CAST(epoch AS TEXT), CAST(last AS TEXT), CAST(root AS TEXT)";

const TIP: &str = "SELECT CAST(epoch AS TEXT), CAST(last AS TEXT), CAST(root AS TEXT), CAST(checksum AS TEXT) FROM mws_head WHERE session = CAST($1::text AS BIGINT)";

const GATE: &str = "WITH d AS (SELECT CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer) AS day), h AS (UPDATE mws_head SET last = CAST($3::text AS BIGINT), checksum = CAST($4::text AS BIGINT), root = CASE WHEN $5::text = '1' THEN CAST($3::text AS BIGINT) ELSE mws_head.root END, root_day = CASE WHEN $5::text = '1' THEN d.day ELSE mws_head.root_day END FROM d WHERE mws_head.session = CAST($1::text AS BIGINT) AND mws_head.epoch = CAST($2::text AS BIGINT) AND mws_head.last = CAST($3::text AS BIGINT) - 1 RETURNING mws_head.session, d.day), g AS (INSERT INTO mws_gate (session, seq, day, body) SELECT h.session, CAST($3::text AS BIGINT), h.day, decode($6::text, 'hex') FROM h RETURNING 1), c AS (INSERT INTO mws_chunk (session, seq, ord, day, hash, body) SELECT h.session, CAST($3::text AS BIGINT), CAST(u.ord AS integer) - 1, h.day, decode(u.hash, 'hex'), decode(u.body, 'hex') FROM h, unnest(string_to_array($7::text, ','), string_to_array($8::text, ',')) WITH ORDINALITY AS u(hash, body, ord) RETURNING 1) SELECT CAST((SELECT count(*) FROM g) AS TEXT), CAST((SELECT count(*) FROM c) AS TEXT)";

const LIVE: &str = "SELECT CAST(h.epoch AS TEXT), CAST(h.last AS TEXT), CAST(h.root AS TEXT), CAST(g.seq AS TEXT), encode(g.body, 'hex') FROM mws_head h LEFT JOIN LATERAL (SELECT mws_gate.seq, mws_gate.body FROM mws_gate WHERE mws_gate.session = h.session AND mws_gate.seq >= greatest(h.root, 1) AND mws_gate.seq <= h.last AND mws_gate.day >= h.root_day ORDER BY mws_gate.seq) g ON true WHERE h.session = CAST($1::text AS BIGINT)";

const CHUNKS: &str = "SELECT CAST(k.at AS TEXT), encode(c.hash, 'hex'), encode(c.body, 'hex') FROM unnest(CAST(string_to_array($2::text, ',') AS BIGINT[]), CAST(string_to_array($3::text, ',') AS INTEGER[])) WITH ORDINALITY AS k(seq, ord, at) JOIN mws_chunk c ON c.session = CAST($1::text AS BIGINT) AND c.seq = k.seq AND c.ord = k.ord AND c.day >= (SELECT root_day FROM mws_head WHERE session = CAST($1::text AS BIGINT)) ORDER BY k.at";

const TEMPLATE: &str =
    "SELECT encode(body, 'hex') FROM mws_template WHERE digest = decode($1::text, 'hex')";

const PUT_TEMPLATE: &str = "INSERT INTO mws_template (digest, body) VALUES (decode($1::text, 'hex'), decode($2::text, 'hex')) ON CONFLICT (digest) DO NOTHING";

const REBASE: &str =
    "SELECT id FROM mws_head WHERE root_day < CAST($1::text AS integer) ORDER BY session";

const RETIRE: &str = "SELECT CAST(mws_retire(CAST($1::text AS integer)) AS TEXT)";

const FORGET: &str =
    "DELETE FROM mws_head WHERE session = CAST($1::text AS BIGINT) AND id = $2::text RETURNING 1";

const HEX: &[u8; 16] = b"0123456789abcdef";

fn hex_into(text: &mut String, bytes: &[u8]) {
    text.reserve(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::new();
    hex_into(&mut text, bytes);
    text
}

fn nibble(digit: u8) -> Result<u8, StoreError> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        b'A'..=b'F' => Ok(digit - b'A' + 10),
        _ => Err(invalid("a bytea column is not hex")),
    }
}

fn unhex(text: &str) -> Result<Vec<u8>, StoreError> {
    let digits = text.as_bytes();
    if !digits.len().is_multiple_of(2) {
        return Err(invalid("a bytea column has an odd number of hex digits"));
    }
    digits
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[high, low]| Ok((nibble(*high)? << 4) | nibble(*low)?))
        .collect()
}

fn invalid(message: impl Into<String>) -> StoreError {
    StoreError::Backend(message.into())
}

const fn signed(value: u64) -> i64 {
    i64::from_ne_bytes(value.to_ne_bytes())
}

const fn unsigned(value: i64) -> u64 {
    u64::from_ne_bytes(value.to_ne_bytes())
}

fn column(row: &SqlRow, at: usize) -> Result<Option<&str>, StoreError> {
    row.get(at)
        .map(Option::as_deref)
        .ok_or_else(|| invalid(format!("a mws row has no column {at}")))
}

fn present(row: &SqlRow, at: usize) -> Result<&str, StoreError> {
    column(row, at)?.ok_or_else(|| invalid(format!("a mws row's column {at} is NULL")))
}

fn number(row: &SqlRow, at: usize) -> Result<u64, StoreError> {
    present(row, at)?
        .parse::<u64>()
        .map_err(|error| invalid(format!("a mws row's column {at}: {error}")))
}

fn signed_number(row: &SqlRow, at: usize) -> Result<i64, StoreError> {
    present(row, at)?
        .parse::<i64>()
        .map_err(|error| invalid(format!("a mws row's column {at}: {error}")))
}

fn head_of(row: &SqlRow) -> Result<Head, StoreError> {
    Ok(Head {
        epoch: number(row, 0)?,
        last: number(row, 1)?,
        root: number(row, 2)?,
    })
}

fn one(results: Vec<Vec<SqlRow>>) -> Result<Vec<SqlRow>, StoreError> {
    let count = results.len();
    let mut results = results.into_iter();
    match (results.next(), results.next()) {
        (Some(rows), None) => Ok(rows),
        _ => Err(invalid(format!(
            "a mws statement answered {count} result sets"
        ))),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retire {
    pub before_day: u32,
    pub rebase: Vec<String>,
}

pub struct SqlGates<H: ?Sized> {
    host: Arc<H>,
}

impl<H: Sql + ?Sized> SqlGates<H> {
    pub async fn open(host: Arc<H>, days_ahead: u32) -> Result<Self, StoreError> {
        if host.dialect() != SqlDialect::Postgres {
            return Err(invalid("the gate log's SQL store runs only on Postgres"));
        }
        migrate_format(host.as_ref(), FAMILY, &MIGRATIONS).await?;
        let gates = Self { host };
        gates.days(days_ahead).await?;
        Ok(gates)
    }

    pub async fn days(&self, ahead: u32) -> Result<(), StoreError> {
        let count = ahead
            .checked_add(1)
            .ok_or_else(|| invalid("a day count past u32"))?
            .to_string();
        self.statement(SqlAccess::Schema, "mws_days", DAYS, vec![&count])
            .await
            .map(drop)
    }

    pub async fn rebase_plan(&self, before_day: u32) -> Result<Retire, StoreError> {
        let day = before_day.to_string();
        let rows = self
            .statement(SqlAccess::Read, "mws_rebase", REBASE, vec![&day])
            .await?;
        let rebase = rows
            .iter()
            .map(|row| present(row, 0).map(str::to_owned))
            .collect::<Result<_, _>>()?;
        Ok(Retire { before_day, rebase })
    }

    pub async fn retire(&self, before_day: u32) -> Result<u64, StoreError> {
        let day = before_day.to_string();
        let rows = self
            .statement(SqlAccess::Schema, "mws_retire", RETIRE, vec![&day])
            .await?;
        match rows.first() {
            Some(row) => number(row, 0),
            None => Err(invalid("mws_retire answered no row")),
        }
    }

    pub async fn forget(&self, session: &Session) -> Result<bool, StoreError> {
        let key = signed(session.key()).to_string();
        let rows = self
            .statement(
                SqlAccess::Write,
                "mws_forget",
                FORGET,
                vec![&key, session.id()],
            )
            .await?;
        Ok(!rows.is_empty())
    }

    async fn statement(
        &self,
        access: SqlAccess,
        operation: &'static str,
        sql: &'static str,
        params: Vec<&str>,
    ) -> Result<Vec<SqlRow>, StoreError> {
        let statements = [SqlStatement { sql, params }];
        let results = match access {
            SqlAccess::Write => {
                self.host
                    .write(Settle::Durable, operation, &statements)
                    .await?
            }
            SqlAccess::Read | SqlAccess::Schema | SqlAccess::Autocommit => {
                self.host.run(access, operation, &statements).await?
            }
        };
        one(results)
    }

    async fn claim_now(&self, session: &Session) -> Result<Head, StoreError> {
        let key = signed(session.key()).to_string();
        let rows = self
            .statement(
                SqlAccess::Write,
                "mws_claim",
                CLAIM,
                vec![&key, session.id()],
            )
            .await?;
        match rows.first() {
            Some(row) => head_of(row),
            None => Err(StoreError::NotCommitted(format!(
                "session {} shares its key with another session",
                session.id()
            ))),
        }
    }

    async fn tip_now(&self, session: &Session) -> Result<Option<Tip>, StoreError> {
        let key = signed(session.key()).to_string();
        let rows = self
            .statement(SqlAccess::Read, "mws_tip", TIP, vec![&key])
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let head = head_of(row)?;
        let check = (head.last > 0)
            .then(|| signed_number(row, 3).map(unsigned))
            .transpose()?;
        Ok(Some(Tip { head, check }))
    }

    async fn append_now(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
    ) -> Result<Head, GateError> {
        let seq = gate.header.seq;
        if crate::sim::mutated(crate::sim::Mutation::SqlGateSplit) {
            self.tip_now(session).await.map_err(GateError::Backend)?;
        }
        if gate.header.epoch != head.epoch || seq != head.next() {
            return Err(self.fenced(session).await);
        }
        let checksum = check(&gate.bytes)
            .ok_or_else(|| GateError::Backend(invalid("a gate shorter than its check")))?;
        let key = signed(session.key()).to_string();
        let epoch = signed(head.epoch).to_string();
        let at = signed(seq).to_string();
        let checksum = signed(checksum).to_string();
        let compaction = if gate.header.kind == Kind::Compaction {
            "1"
        } else {
            "0"
        };
        let body = hex(&gate.bytes);
        let mut hashes = String::new();
        let mut bodies = String::new();
        for (at, row) in gate.chunks.iter().enumerate() {
            if at > 0 {
                hashes.push(',');
                bodies.push(',');
            }
            hex_into(&mut hashes, &row.hash);
            hex_into(&mut bodies, &row.body);
        }
        let statements = [SqlStatement {
            sql: GATE,
            params: vec![
                &key, &epoch, &at, &checksum, compaction, &body, &hashes, &bodies,
            ],
        }];
        let results = match self
            .host
            .write(Settle::Durable, "mws_gate", &statements)
            .await
        {
            Ok(results) => results,
            Err(StoreError::Unadmitted { .. } | StoreError::Queued { .. }) => {
                return Err(GateError::Backend(StoreError::NotCommitted(
                    "the gate was never sent".to_owned(),
                )));
            }
            Err(_) => return Err(GateError::Uncertain),
        };
        let rows = one(results).map_err(GateError::Backend)?;
        let row = rows
            .first()
            .ok_or_else(|| GateError::Backend(invalid("the gate statement answered no row")))?;
        let gates = number(row, 0).map_err(GateError::Backend)?;
        let chunks = number(row, 1).map_err(GateError::Backend)?;
        match gates {
            1 if chunks == gate.chunks.len() as u64 => Ok(head.after(gate.header.kind, seq)),
            1 => Err(GateError::Backend(invalid(format!(
                "gate {seq} landed {chunks} of {} chunk rows",
                gate.chunks.len()
            )))),
            0 if crate::sim::mutated(crate::sim::Mutation::SqlFenceUnchecked) => {
                Ok(head.after(gate.header.kind, seq))
            }
            0 => {
                let tip = self
                    .tip_now(session)
                    .await
                    .map_err(|_| GateError::Uncertain)?
                    .ok_or_else(|| {
                        GateError::Backend(StoreError::NotCommitted(
                            "the session was never claimed".to_owned(),
                        ))
                    })?;
                match resolve(gate, head, tip) {
                    Resolution::Committed(head) => Ok(head),
                    Resolution::Retry | Resolution::Fenced(_) => {
                        Err(GateError::Fenced { head: tip.head })
                    }
                }
            }
            landed => Err(GateError::Backend(invalid(format!(
                "gate {seq} landed {landed} gate rows"
            )))),
        }
    }

    async fn fenced(&self, session: &Session) -> GateError {
        match self.tip_now(session).await {
            Ok(Some(tip)) => GateError::Fenced { head: tip.head },
            Ok(None) => GateError::Backend(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            )),
            Err(error) => GateError::Backend(error),
        }
    }

    async fn live_now(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Head, StoreError> {
        let key = signed(session.key()).to_string();
        let rows = self
            .statement(SqlAccess::Read, "mws_live", LIVE, vec![&key])
            .await?;
        let Some(first) = rows.first() else {
            return Err(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            ));
        };
        let head = head_of(first)?;
        sink.head(head)?;
        let mut expected = head.first();
        for row in &rows {
            let Some(seq) = column(row, 3)? else {
                continue;
            };
            let seq = seq
                .parse::<u64>()
                .map_err(|error| invalid(format!("a gate seq: {error}")))?;
            if seq != expected {
                return Err(invalid(format!(
                    "the live gates skip from {expected} to {seq}"
                )));
            }
            sink.gate(seq, &unhex(present(row, 4)?)?)?;
            expected += 1;
        }
        if expected != head.last + 1 && head.last > 0 {
            return Err(invalid(format!(
                "the live gates end at {} below the head's {}",
                expected - 1,
                head.last
            )));
        }
        Ok(head)
    }

    async fn chunks_now(
        &self,
        session: &Session,
        keys: &[ChunkKey],
        sink: &mut dyn ChunkSink,
    ) -> Result<(), StoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let key = signed(session.key()).to_string();
        let seqs = keys
            .iter()
            .map(|chunk| chunk.seq.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let ords = keys
            .iter()
            .map(|chunk| chunk.ord.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let rows = self
            .statement(
                SqlAccess::Read,
                "mws_chunks",
                CHUNKS,
                vec![&key, &seqs, &ords],
            )
            .await?;
        if rows.len() != keys.len() {
            return Err(StoreError::NotCommitted(format!(
                "{} of {} chunk rows are missing",
                keys.len() - rows.len(),
                keys.len()
            )));
        }
        for (at, (row, chunk)) in rows.iter().zip(keys).enumerate() {
            if number(row, 0)? != at as u64 + 1 {
                return Err(StoreError::NotCommitted(
                    "a chunk row is missing".to_owned(),
                ));
            }
            let stored: Hash = unhex(present(row, 1)?)?
                .try_into()
                .map_err(|_| invalid(format!("a chunk hash is not {HASH_BYTES} bytes")))?;
            if stored != chunk.hash {
                return Err(invalid("a chunk row holds another hash"));
            }
            sink.chunk(*chunk, &unhex(present(row, 2)?)?)?;
        }
        Ok(())
    }

    async fn template_now(&self, digest: &Hash) -> Result<Option<Vec<u8>>, StoreError> {
        let digest = hex(digest);
        let rows = self
            .statement(SqlAccess::Read, "mws_template", TEMPLATE, vec![&digest])
            .await?;
        rows.first().map(|row| unhex(present(row, 0)?)).transpose()
    }

    async fn put_template_now(&self, digest: &Hash, body: &[u8]) -> Result<(), StoreError> {
        let digest = hex(digest);
        let body = hex(body);
        self.statement(
            SqlAccess::Write,
            "mws_put_template",
            PUT_TEMPLATE,
            vec![&digest, &body],
        )
        .await
        .map(drop)
    }
}

impl<H: Sql + ?Sized> GateStore for SqlGates<H> {
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.claim_now(session))
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        Box::pin(self.tip_now(session))
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.append_now(session, head, gate))
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.live_now(session, sink))
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.chunks_now(session, keys, sink))
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(self.template_now(digest))
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.put_template_now(digest, body))
    }
}
