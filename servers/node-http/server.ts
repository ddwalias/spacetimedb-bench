import http from 'node:http';
import postgres from 'postgres';

const PG_URL = process.env.PG_URL;
if (!PG_URL) throw new Error('PG_URL not set');

const sql = postgres(PG_URL, { max: 200 });

// Ensure database is ready (initialized by setup-docker)

interface RpcRequest {
    name?: string;
    args?: Record<string, unknown>;
}

interface RpcResponse {
    ok: boolean;
    result?: unknown;
    error?: string;
}

async function rpcSeed(args: Record<string, unknown>): Promise<void> {
    const count = Number(args.accounts ?? process.env.SEED_ACCOUNTS ?? 0);
    const initial = BigInt(
        (args.initialBalance as string | number) ??
        process.env.SEED_INITIAL_BALANCE ??
        '0',
    );

    if (!Number.isInteger(count) || count <= 0) throw new Error('invalid accounts');

    await sql.begin(async (sql) => {
        await sql`DELETE FROM accounts`;

        const batchSize = 10_000;
        for (let start = 0; start < count; start += batchSize) {
            const end = Math.min(start + batchSize, count);
            const rows = [];
            for (let id = start; id < end; id++) {
                rows.push({ id, balance: initial });
            }
            await sql`INSERT INTO accounts ${sql(rows)}`;
        }
    });

    console.log(`[node-http] seeded ${count} accounts with balance ${initial}`);
}

async function rpcTransfer(args: Record<string, unknown>): Promise<void> {
    const fromId = Number(args.from ?? args.from_id);
    const toId = Number(args.to ?? args.to_id);
    const amount = Number(args.amount);

    if (!Number.isInteger(fromId) || !Number.isInteger(toId) || !Number.isFinite(amount))
        throw new Error('invalid transfer args');
    if (fromId === toId || amount <= 0) return;

    const delta = BigInt(amount);

    // Single-statement transfer: locks rows, checks balance, updates both — 1 roundtrip
    const result = await sql`
        WITH locked AS (
            SELECT id, balance FROM accounts WHERE id IN (${fromId}, ${toId}) ORDER BY id FOR UPDATE
        ),
        valid AS (
            SELECT * FROM locked
            WHERE (SELECT count(*) FROM locked) = 2
              AND (SELECT balance FROM locked WHERE id = ${fromId}) >= ${delta}
        )
        UPDATE accounts AS a
        SET balance = CASE
            WHEN a.id = ${fromId} THEN (SELECT balance FROM valid WHERE id = ${fromId}) - ${delta}
            WHEN a.id = ${toId} THEN (SELECT balance FROM valid WHERE id = ${toId}) + ${delta}
        END
        FROM valid
        WHERE a.id IN (${fromId}, ${toId})`;

    if (result.count !== 2) {
        throw new Error('insufficient_funds');
    }
}

async function rpcGetAccount(args: Record<string, unknown>) {
    const id = Number(args.id);
    if (!Number.isInteger(id)) throw new Error('invalid id');

    const rows = await sql<{ id: number; balance: bigint }[]>`
        SELECT id, balance FROM accounts WHERE id = ${id} LIMIT 1
    `;
    if (rows.length === 0) return null;
    return { id: rows[0].id, balance: rows[0].balance.toString() };
}

async function rpcVerify() {
    const initial = BigInt(process.env.SEED_INITIAL_BALANCE ?? '0');
    const rows = await sql<{ count: bigint; total: bigint; changed: bigint }[]>`
    SELECT
      COUNT(*)::bigint AS count,
      COALESCE(SUM(balance), 0)::bigint AS total,
      SUM(CASE WHEN balance != ${initial} THEN 1 ELSE 0 END)::bigint AS changed
    FROM accounts
  `;
    const row = rows[0];
    const count = row.count;
    const total = row.total;
    const expected = initial * count;
    if (count === 0n) throw new Error('verify failed: no accounts');
    if (total !== expected)
        throw new Error(`verify failed: total=${total} expected=${expected}`);
    return { accounts: count.toString(), total: total.toString(), changed: row.changed.toString() };
}

async function handleRpc(body: RpcRequest): Promise<RpcResponse> {
    const name = body?.name;
    const args = body?.args ?? {};
    if (!name) return { ok: false, error: 'missing name' };

    try {
        switch (name) {
            case 'health':
                return { ok: true, result: { status: 'ok' } };
            case 'seed':
                await rpcSeed(args);
                return { ok: true };
            case 'transfer':
                await rpcTransfer(args);
                return { ok: true };
            case 'getAccount':
                return { ok: true, result: await rpcGetAccount(args) };
            case 'verify':
                return { ok: true, result: await rpcVerify() };
            default:
                return { ok: false, error: `unknown method: ${name}` };
        }
    } catch (err: any) {
        return { ok: false, error: err.message ?? 'internal error' };
    }
}

const port = Number(process.env.PORT ?? 4101);

const server = http.createServer((req, res) => {
    if (req.method === 'POST' && req.url === '/rpc') {
        const chunks: Buffer[] = [];
        req.on('data', (chunk: Buffer) => {
            chunks.push(chunk);
        });
        req.on('end', async () => {
            let body: RpcRequest;
            try {
                body = JSON.parse(Buffer.concat(chunks).toString());
            } catch {
                res.statusCode = 400;
                res.setHeader('content-type', 'application/json');
                res.end(JSON.stringify({ ok: false, error: 'invalid json' }));
                return;
            }
            const rsp = await handleRpc(body);
            res.statusCode = rsp.ok ? 200 : 500;
            res.setHeader('content-type', 'application/json');
            res.end(JSON.stringify(rsp));
        });
        return;
    }

    if (req.method === 'GET' && req.url === '/health') {
        res.statusCode = 200;
        res.end('ok');
        return;
    }

    res.statusCode = 404;
    res.end('not found');
});

server.listen(port, () => {
    console.log(`[node-http] listening on http://localhost:${port}`);
});
