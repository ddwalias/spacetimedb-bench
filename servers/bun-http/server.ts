import { SQL } from 'bun';

const PG_URL = process.env.PG_URL;
if (!PG_URL) throw new Error('PG_URL not set');

const sql = new SQL(PG_URL);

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
        (args.initialBalance as string | number) ?? process.env.SEED_INITIAL_BALANCE ?? '0',
    );
    if (!Number.isInteger(count) || count <= 0) throw new Error('invalid accounts');

    await sql.begin(async (sql) => {
        await sql`TRUNCATE TABLE accounts`;

        await sql`
            INSERT INTO accounts (id, balance)
            SELECT i, ${initial}
            FROM generate_series(0, ${count - 1}) AS t(i)
        `;
    });
    console.log(`[bun-http] seeded ${count} accounts`);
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
        WHERE a.id IN (${fromId}, ${toId})
        RETURNING 1`;

    if (result.length !== 2) {
        throw new Error('insufficient_funds');
    }
}

async function rpcGetAccount(args: Record<string, unknown>) {
    const id = Number(args.id);
    if (!Number.isInteger(id)) throw new Error('invalid id');
    const rows = await sql<{ id: number; balance: bigint }>`
        SELECT id, balance FROM accounts WHERE id = ${id} LIMIT 1
    `;
    if (rows.length === 0) return null;
    return { id: rows[0].id, balance: rows[0].balance.toString() };
}

async function rpcVerify() {
    const initial = BigInt(process.env.SEED_INITIAL_BALANCE ?? '0');
    const rows = await sql<{ count: bigint; total: bigint; changed: bigint }>`
        SELECT COUNT(*)::bigint AS count,
               COALESCE(SUM(balance), 0)::bigint AS total,
               SUM(CASE WHEN balance != ${initial} THEN 1 ELSE 0 END)::bigint AS changed
        FROM accounts
    `;
    const row = rows[0];
    const count = row.count;
    const total = row.total;
    const expected = initial * count;
    if (count === 0n) throw new Error('verify failed: no accounts');
    if (total !== expected) throw new Error(`verify failed: total=${total} expected=${expected}`);
    return { accounts: count.toString(), total: total.toString(), changed: row.changed.toString() };
}

async function handleRpc(body: RpcRequest): Promise<RpcResponse> {
    const name = body?.name;
    const args = body?.args ?? {};
    if (!name) return { ok: false, error: 'missing name' };
    try {
        switch (name) {
            case 'health': return { ok: true, result: { status: 'ok' } };
            case 'seed': await rpcSeed(args); return { ok: true };
            case 'transfer': await rpcTransfer(args); return { ok: true };
            case 'getAccount': return { ok: true, result: await rpcGetAccount(args) };
            case 'verify': return { ok: true, result: await rpcVerify() };
            default: return { ok: false, error: `unknown method: ${name}` };
        }
    } catch (err: any) {
        return { ok: false, error: err.message ?? 'internal error' };
    }
}

const port = Number(process.env.PORT ?? 4102);

Bun.serve({
    port,
    async fetch(req) {
        const url = new URL(req.url);

        if (req.method === 'POST' && url.pathname === '/rpc') {
            let body: RpcRequest;
            try {
                body = await req.json() as RpcRequest;
            } catch {
                return new Response(JSON.stringify({ ok: false, error: 'invalid json' }), {
                    status: 400,
                    headers: { 'content-type': 'application/json' },
                });
            }
            const rsp = await handleRpc(body);
            return new Response(JSON.stringify(rsp), {
                status: rsp.ok ? 200 : 500,
                headers: { 'content-type': 'application/json' },
            });
        }

        if (req.method === 'GET' && url.pathname === '/health') {
            return new Response('ok', { status: 200 });
        }

        return new Response('not found', { status: 404 });
    },
});

console.log(`[bun-http] listening on http://localhost:${port}`);
