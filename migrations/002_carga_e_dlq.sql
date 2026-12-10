-- Entrega 3: mais ativos para o teste de carga (meta de 2.000 ordens/s em
-- 10 ativos) e a "oferta total" de cada ativo, usada para conferir a
-- conservação de saldo depois dos testes (make verify).

-- 2.000 usuários de carga (trader0001 a trader2000), cada um com saldo nos
-- 10 ativos. Com poucos usuários, toda ordem disputa a mesma linha de
-- carteira (lock da linha) e o teste mede a contenção, não o sistema.
INSERT INTO users (id, name)
SELECT format('trader%s', lpad(n::text, 4, '0')), format('Trader %s', n) FROM generate_series(1, 2000) AS n;

INSERT INTO wallets (user_id, asset, available)
SELECT u.id, a.asset, a.amount
FROM users u
CROSS JOIN (VALUES ('BRL', 1000000000000), ('BTC', 1000000000), ('ETH', 1000000000), ('SOL', 1000000000),
                   ('ADA', 1000000000), ('DOT', 1000000000), ('XRP', 1000000000), ('LTC', 1000000000),
                   ('LINK', 1000000000), ('AVAX', 1000000000), ('DOGE', 1000000000)) AS a (asset, amount)
WHERE u.id LIKE 'trader%';

-- Ativo usado só na demonstração e no smoke test (make smoke), fora do teste
-- de carga: o livro dele fica limpo para mostrar uma negociação isolada.
INSERT INTO wallets (user_id, asset, available)
SELECT id, 'UFPB', 1000 FROM users WHERE id IN ('alice', 'bob', 'carol', 'dave');

-- Nenhuma operação cria nem destrói valor: a reserva move de available para
-- locked, e a liquidação move entre usuários. A soma por ativo é constante.
CREATE TABLE asset_supply (
    asset  TEXT PRIMARY KEY,
    total  NUMERIC NOT NULL
);
INSERT INTO asset_supply (asset, total)
SELECT asset, sum(available + locked) FROM wallets GROUP BY asset;

-- Dead Letter Queue da liquidação: negociação que falha por erro permanente
-- (violação de restrição) é guardada aqui para análise, em vez de travar a
-- partição inteira de trades com tentativas infinitas.
CREATE TABLE settlement_dlq (
    trade_id   TEXT PRIMARY KEY,
    payload    JSONB NOT NULL,
    error      TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
