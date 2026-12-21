-- postgres: минимальная проектная схема ДЗ 2, НЕ миграция готового приложения.
-- PostgreSQL 17+. Схема исполняема в пустой БД; запросы ниже оформлены PREPARE.
-- Правила транзакций/авторизации описаны после DDL. UUID генерирует вызывающий.
CREATE TABLE accounts (
  account_id uuid PRIMARY KEY, email text NOT NULL UNIQUE, password_hash text NOT NULL,
  role text NOT NULL CHECK (role IN ('player','moderator','operator')),
  blocked boolean NOT NULL DEFAULT false, connection_epoch bigint NOT NULL DEFAULT 0,
  last_grant_at timestamptz, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE sessions (
  token_hash bytea PRIMARY KEY, account_id uuid NOT NULL REFERENCES accounts,
  expires_at timestamptz NOT NULL
);
CREATE INDEX sessions_account ON sessions(account_id);
CREATE TABLE wallets (
  account_id uuid PRIMARY KEY REFERENCES accounts, chips bigint NOT NULL CHECK(chips>=0),
  version bigint NOT NULL DEFAULT 0
);
CREATE TABLE tables (
  table_id uuid PRIMARY KEY, mode text NOT NULL CHECK(mode IN ('pvp','training')),
  learner_id uuid REFERENCES accounts, big_blind bigint NOT NULL CHECK(big_blind>0),
  accepting boolean NOT NULL DEFAULT true, version bigint NOT NULL DEFAULT 0,
  owner_epoch bigint NOT NULL DEFAULT 0, owner_id text NOT NULL,
  hand_id uuid, turn_id bigint NOT NULL DEFAULT 0,
  state_ciphertext bytea NOT NULL, expires_at timestamptz,
  CHECK ((mode='training') = (learner_id IS NOT NULL))
);
CREATE UNIQUE INDEX one_training_table ON tables(learner_id) WHERE mode='training' AND accepting;
CREATE INDEX lobby_lookup ON tables(big_blind,table_id) WHERE accepting AND mode='pvp';
CREATE TABLE seats (
  table_id uuid NOT NULL REFERENCES tables, seat smallint NOT NULL CHECK(seat BETWEEN 0 AND 5),
  account_id uuid NOT NULL REFERENCES accounts, stack bigint NOT NULL CHECK(stack>=0),
  pending_exit boolean NOT NULL DEFAULT false, sit_out_until timestamptz,
  PRIMARY KEY(table_id,seat), UNIQUE(table_id,account_id)
);
CREATE INDEX seats_account ON seats(account_id,table_id);
CREATE TABLE commands (
  account_id uuid NOT NULL REFERENCES accounts, request_id uuid NOT NULL,
  operation text NOT NULL, body_hash bytea NOT NULL, result jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(account_id,request_id)
);
CREATE INDEX commands_retention ON commands(created_at);
CREATE TABLE moves (
  table_id uuid NOT NULL REFERENCES tables, version bigint NOT NULL, hand_id uuid,
  turn_id bigint, event_id uuid NOT NULL UNIQUE, state_ciphertext bytea NOT NULL,
  is_turn_result boolean NOT NULL DEFAULT false, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(table_id,version)
);
CREATE UNIQUE INDEX one_turn_result ON moves(table_id,hand_id,turn_id) WHERE is_turn_result;
CREATE TABLE chip_operations (
  operation_id uuid PRIMARY KEY, kind text NOT NULL,
  provider text, provider_reference text,
  emission bigint NOT NULL DEFAULT 0, created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(provider,provider_reference)
);
CREATE TABLE chip_entries (
  operation_id uuid NOT NULL REFERENCES chip_operations, entry_no smallint NOT NULL,
  account_id uuid REFERENCES accounts, table_id uuid REFERENCES tables,
  bucket text NOT NULL CHECK(bucket IN ('wallet','stack','pot')), delta bigint NOT NULL,
  PRIMARY KEY(operation_id,entry_no)
);
CREATE INDEX ledger_account_time ON chip_entries(account_id,operation_id);
CREATE INDEX operations_retention ON chip_operations(created_at);
CREATE TABLE packages (
  package_id text PRIMARY KEY, chips bigint NOT NULL CHECK(chips>0),
  amount_minor bigint NOT NULL CHECK(amount_minor>0), currency char(3) NOT NULL,
  active boolean NOT NULL DEFAULT true
);
CREATE TABLE provider_operations (
  operation_id uuid PRIMARY KEY, account_id uuid NOT NULL REFERENCES accounts,
  provider text NOT NULL CHECK(provider IN ('payment','ad')),
  chips bigint NOT NULL CHECK(chips>0), amount_minor bigint NOT NULL CHECK(amount_minor>=0),
  currency char(3) NOT NULL, status text NOT NULL CHECK(status IN ('pending','credited','declined','reversed')),
  provider_reference text, url text, created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(provider,provider_reference)
);
CREATE TABLE provider_receipts (
  provider text NOT NULL, event_id text NOT NULL,
  operation_id uuid NOT NULL REFERENCES provider_operations,
  payload_hash bytea NOT NULL, status text NOT NULL, received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(provider,event_id)
);
CREATE TABLE hands (
  hand_id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES tables,
  table_sequence bigint NOT NULL, training boolean NOT NULL,
  ended_at timestamptz NOT NULL, state_ciphertext bytea NOT NULL,
  UNIQUE(table_id,table_sequence)
);
CREATE TABLE outbox (
  event_id uuid PRIMARY KEY, table_id uuid NOT NULL, table_sequence bigint NOT NULL,
  hand_id uuid NOT NULL REFERENCES hands, payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz,
  lease_until timestamptz, UNIQUE(table_id,table_sequence)
);
CREATE INDEX outbox_pending ON outbox(created_at) WHERE published_at IS NULL;
CREATE TABLE inbox (event_id uuid PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE hand_history (
  account_id uuid NOT NULL REFERENCES accounts, hand_id uuid NOT NULL REFERENCES hands,
  ended_at timestamptz NOT NULL, view_json jsonb NOT NULL, projected_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(account_id,hand_id)
);
CREATE INDEX history_page ON hand_history(account_id,ended_at DESC,hand_id);
CREATE TABLE progress (
  account_id uuid NOT NULL REFERENCES accounts, lesson_id text NOT NULL,
  assisted_attempts bigint NOT NULL DEFAULT 0, unassisted_attempts bigint NOT NULL DEFAULT 0,
  correct_assisted bigint NOT NULL DEFAULT 0, correct_unassisted bigint NOT NULL DEFAULT 0,
  version bigint NOT NULL DEFAULT 0, PRIMARY KEY(account_id,lesson_id)
);
CREATE TABLE exercises (
  exercise_id uuid PRIMARY KEY, account_id uuid NOT NULL REFERENCES accounts,
  lesson_id text NOT NULL, assisted boolean NOT NULL, expected_answer text NOT NULL,
  answered boolean NOT NULL DEFAULT false
);
CREATE TABLE dialogues (
  request_id uuid PRIMARY KEY, account_id uuid NOT NULL REFERENCES accounts,
  table_id uuid NOT NULL REFERENCES tables, state_version bigint NOT NULL,
  body_hash bytea NOT NULL, status text NOT NULL, text_ciphertext bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX one_generation ON dialogues(account_id) WHERE status='running';
CREATE INDEX dialogue_retention ON dialogues(created_at);
CREATE TABLE audit (
  audit_id uuid PRIMARY KEY, actor_id uuid NOT NULL REFERENCES accounts,
  action text NOT NULL, subject_id uuid NOT NULL, reason text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_time ON audit(created_at DESC,audit_id);

-- Операции gateway. Каждый Q_* — логическая транзакция; LOAD считает её вызовы,
-- не SQL statements. Ниже перечислены конкретные запросы, составляющие транзакции.
-- x-scenarios: S1,S2,S3,S4,S5. Q_Auth — один раз на каждый авторизованный HTTP запрос
-- (в нагрузке верхняя оценка: все запросы, включая гостей). WS проверяет при upgrade,
-- затем epoch/отзыв на каждом событии; бизнес-транзакция проверяет accounts под lock.
PREPARE Q_Auth(bytea) AS
 SELECT a.account_id,a.role,a.blocked,a.connection_epoch FROM sessions s JOIN accounts a USING(account_id)
 WHERE s.token_hash=$1 AND s.expires_at>now();
-- x-scenarios: S1. Q_Lobby, <=50; snapshot source_at=statement_timestamp().
PREPARE Q_Lobby(bigint,uuid) AS
 SELECT t.table_id,t.big_blind,count(s.account_id) AS occupied,statement_timestamp() AS source_at
 FROM tables t LEFT JOIN seats s USING(table_id)
 WHERE t.mode='pvp' AND t.accepting AND t.big_blind=$1 AND t.table_id>$2
 GROUP BY t.table_id ORDER BY t.table_id LIMIT 50;
-- x-scenarios: S5. Q_Read: все критичные чтения только primary.
PREPARE Q_Balance(uuid) AS SELECT chips,version FROM wallets WHERE account_id=$1;
PREPARE Q_History(uuid,timestamptz,uuid) AS
 SELECT hand_id,view_json,projected_at FROM hand_history
 WHERE account_id=$1 AND (ended_at,hand_id)<($2,$3) ORDER BY ended_at DESC,hand_id DESC LIMIT 20;
PREPARE Q_Hand(uuid,uuid) AS SELECT view_json FROM hand_history WHERE account_id=$1 AND hand_id=$2;
PREPARE Q_Ledger(uuid,timestamptz) AS
 SELECT o.operation_id,o.kind,e.delta,o.created_at FROM chip_entries e JOIN chip_operations o USING(operation_id)
 WHERE e.account_id=$1 AND o.created_at<$2 ORDER BY o.created_at DESC LIMIT 50;
PREPARE Q_Progress(uuid) AS SELECT * FROM progress WHERE account_id=$1;
PREPARE Q_Packages AS SELECT * FROM packages WHERE active ORDER BY package_id;
PREPARE Q_Purchase(uuid,uuid) AS SELECT * FROM provider_operations WHERE account_id=$1 AND operation_id=$2;
-- x-scenarios: S4. Q_Connect — BEGIN; lock account; replay key; increment epoch;
-- read seats/training; store result/ticket hash; COMMIT. Old epoch cannot commit a move.
PREPARE Q_Connect(uuid) AS UPDATE accounts SET connection_epoch=connection_epoch+1 WHERE account_id=$1 RETURNING connection_epoch;
PREPARE Q_AccountTables(uuid) AS
 SELECT table_id FROM seats WHERE account_id=$1 UNION SELECT table_id FROM tables WHERE learner_id=$1 AND accepting;
-- x-scenarios: S1,S2,S3,S4,S5. Q_Key/Q_LockAccounts выполняются внутри изменений.
PREPARE Q_Key(uuid,uuid) AS SELECT body_hash,result FROM commands WHERE account_id=$1 AND request_id=$2;
PREPARE Q_LockAccounts(uuid[]) AS SELECT * FROM accounts WHERE account_id=ANY($1) ORDER BY account_id FOR UPDATE;
PREPARE Q_LockWallets(uuid[]) AS SELECT * FROM wallets WHERE account_id=ANY($1) ORDER BY account_id FOR UPDATE;
PREPARE Q_SaveResult(uuid,uuid,text,bytea,jsonb) AS INSERT INTO commands VALUES($1,$2,$3,$4,$5,now());
-- x-scenarios: S5. Q_Transfer: BEGIN; Q_LockAccounts(sender,recipient), Q_Key,
-- Q_LockWallets(sorted); validate positive amount and sufficient balance;
-- Q_Debit returns 1 row or rollback; Q_Credit; Q_ChipOperation(emission=0);
-- two Q_ChipEntry; Q_SaveResult; COMMIT. Lost COMMIT response => same key replay.
PREPARE Q_Debit(uuid,bigint) AS UPDATE wallets SET chips=chips-$2,version=version+1 WHERE account_id=$1 AND chips >= $2 AND $2>0 RETURNING *;
PREPARE Q_Credit(uuid,bigint) AS UPDATE wallets SET chips=chips+$2,version=version+1 WHERE account_id=$1 AND $2>0 RETURNING *;
PREPARE Q_ChipOperation(uuid,text,text,text,bigint) AS INSERT INTO chip_operations VALUES($1,$2,$3,$4,$5,now());
PREPARE Q_ChipEntry(uuid,smallint,uuid,uuid,text,bigint) AS INSERT INTO chip_entries VALUES($1,$2,$3,$4,$5,$6);
-- Q_Grant: account lock excludes concurrent join/transfer/register grant.
-- Check no seats, wallet+stack+pot total=0, no pending transfers, last_grant >=24h ago.
-- Q_Credit(10000), emission=10000 and ledger, Q_SaveResult in the same transaction.
PREPARE Q_GrantEligibility(uuid) AS
 SELECT a.account_id FROM accounts a JOIN wallets w USING(account_id)
 WHERE a.account_id=$1 AND w.chips=0 AND (a.last_grant_at IS NULL OR a.last_grant_at<=now()-interval '24 hours')
 AND NOT EXISTS(SELECT 1 FROM seats s WHERE s.account_id=$1)
 AND NOT EXISTS(SELECT 1 FROM tables t WHERE t.learner_id=$1 AND t.accepting);
PREPARE Q_GrantStamp(uuid) AS UPDATE accounts SET last_grant_at=now() WHERE account_id=$1;
-- x-scenarios: S1. Q_Register: account + wallet + start emission + session + result
-- in one transaction; email unique. Q_Login uses password verification in gateway,
-- creates one saved session result. Logout removes token, increments epoch.
PREPARE Q_Register(uuid,text,text) AS INSERT INTO accounts(account_id,email,password_hash,role,last_grant_at) VALUES($1,$2,$3,'player',now());
PREPARE Q_NewWallet(uuid) AS INSERT INTO wallets VALUES($1,10000,1);
PREPARE Q_Login(text) AS SELECT account_id,password_hash FROM accounts WHERE email=$1;
PREPARE Q_Session(bytea,uuid,timestamptz) AS INSERT INTO sessions VALUES($1,$2,$3);
PREPARE Q_Logout(bytea) AS DELETE FROM sessions WHERE token_hash=$1;
-- x-scenarios: S5. Q_CreateProvider: persist server-side quote BEFORE external call;
-- repeat createCheckout/createView uses operation_id; update URL in second tx.
PREPARE Q_CreateProvider(uuid,uuid,text,bigint,bigint,char(3)) AS
 INSERT INTO provider_operations(operation_id,account_id,provider,chips,amount_minor,currency,status)
 VALUES($1,$2,$3,$4,$5,$6,'pending');
PREPARE Q_ProviderURL(uuid,text,text) AS UPDATE provider_operations SET provider_reference=$2,url=$3 WHERE operation_id=$1;
-- Q_Receipt: BEGIN; lock account then provider operation; check verified status,
-- amount/currency/id, event payload hash; already credited => same result;
-- new confirmed => receipt + unique operation emission + wallet credit + status.
-- Reversal: do not blindly debit spent chips; record reversal, block new purchases,
-- open audited support case. No cash withdrawal API. Provider money refund is external.
PREPARE Q_LockProvider(uuid) AS SELECT * FROM provider_operations WHERE operation_id=$1 FOR UPDATE;
PREPARE Q_Receipt(text,text,uuid,bytea,text) AS INSERT INTO provider_receipts VALUES($1,$2,$3,$4,$5,now()) ON CONFLICT DO NOTHING;
PREPARE Q_ProviderStatus(uuid,text) AS UPDATE provider_operations SET status=$2 WHERE operation_id=$1;
-- x-scenarios: S5. Q_SaveProgress: lock account, check idempotency and exercise owner;
-- grade server-side, use exercises.assisted (not client). Mark answered once.
PREPARE Q_Exercise(uuid,uuid) AS SELECT * FROM exercises WHERE exercise_id=$1 AND account_id=$2 FOR UPDATE;
PREPARE Q_MarkAnswered(uuid) AS UPDATE exercises SET answered=true WHERE exercise_id=$1 AND NOT answered RETURNING exercise_id;
PREPARE Q_SaveProgress(uuid,text,bigint,bigint,bigint,bigint) AS
 INSERT INTO progress VALUES($1,$2,$3,$4,$5,$6,1)
 ON CONFLICT(account_id,lesson_id) DO UPDATE SET assisted_attempts=progress.assisted_attempts+$3,
 unassisted_attempts=progress.unassisted_attempts+$4,correct_assisted=progress.correct_assisted+$5,
 correct_unassisted=progress.correct_unassisted+$6,version=progress.version+1 RETURNING *;
PREPARE Q_ResetProgress(uuid) AS DELETE FROM progress WHERE account_id=$1;
-- x-scenarios: S2,S3,S4,S5. Q_Admin: role check and audit in same tx; game drain via Execute.
PREPARE Q_Moderate(uuid,boolean) AS UPDATE accounts SET blocked=$2 WHERE account_id=$1;
PREPARE Q_AuditWrite(uuid,uuid,text,uuid,text) AS INSERT INTO audit VALUES($1,$2,$3,$4,$5,now());
PREPARE Q_AuditRead(timestamptz) AS SELECT * FROM audit WHERE created_at<$1 ORDER BY created_at DESC LIMIT 50;

-- game: Q_Apply — единая транзакция, x-scenarios S2,S3.
-- 1. Lock affected accounts in UUID order, replay Q_Key. Lock table; validate epoch,
--    version, membership/mode, seat limits <=4 PvP OR one training, blocked flag,
--    turn_id/rules. For JOIN lock account before counting seats across all tables.
-- 2. Game computes new state; Q_UpdateState must affect exactly 1 row. Old owner
--    cannot commit. Insert Q_Move, wallet/stack/pot ledger and Q_SaveResult atomically.
-- 3. Hand close additionally Q_HandClose + Q_Outbox. COMMIT synchronous quorum.
-- Bots/timers use deterministic request_id=(table,hand,turn,kind) and same fencing.
-- Training stacks remain exclusively in encrypted state; no chip_entries/wallet.
PREPARE Q_TableLock(uuid) AS SELECT * FROM tables WHERE table_id=$1 FOR UPDATE;
PREPARE Q_UpdateState(uuid,bigint,bigint,bytea,uuid,bigint) AS
 UPDATE tables SET version=version+1,state_ciphertext=$4,hand_id=$5,turn_id=$6
 WHERE table_id=$1 AND version=$2 AND owner_epoch=$3 RETURNING version;
PREPARE Q_Move(uuid,bigint,uuid,bigint,uuid,bytea,boolean) AS INSERT INTO moves VALUES($1,$2,$3,$4,$5,$6,$7,now());
PREPARE Q_Seat(uuid,smallint,uuid,bigint) AS INSERT INTO seats(table_id,seat,account_id,stack) VALUES($1,$2,$3,$4);
PREPARE Q_Stack(uuid,uuid,bigint) AS UPDATE seats SET stack=$3 WHERE table_id=$1 AND account_id=$2;
PREPARE Q_Leave(uuid,uuid) AS UPDATE seats SET pending_exit=true WHERE table_id=$1 AND account_id=$2;
PREPARE Q_RemoveSeat(uuid,uuid) AS DELETE FROM seats WHERE table_id=$1 AND account_id=$2;
PREPARE Q_SitOut(uuid,uuid,timestamptz) AS UPDATE seats SET sit_out_until=$3 WHERE table_id=$1 AND account_id=$2;
PREPARE Q_Drain(uuid) AS UPDATE tables SET accepting=false WHERE table_id=$1;
PREPARE Q_CreateTraining(uuid,uuid,text,bytea) AS
 INSERT INTO tables(table_id,mode,learner_id,big_blind,owner_id,state_ciphertext,expires_at)
 VALUES($1,'training',$2,1,$3,$4,now()+interval '30 minutes');
PREPARE Q_ExpireTraining(uuid) AS UPDATE tables SET accepting=false,expires_at=now() WHERE table_id=$1 AND mode='training';
PREPARE Q_HandClose(uuid,uuid,bigint,boolean,bytea) AS INSERT INTO hands VALUES($1,$2,$3,$4,now(),$5);
PREPARE Q_Outbox(uuid,uuid,bigint,uuid,jsonb) AS INSERT INTO outbox(event_id,table_id,table_sequence,hand_id,payload) VALUES($1,$2,$3,$4,$5);
-- x-scenarios: S4. Q_Restore: snapshot + incremental moves in one REPEATABLE READ tx,
-- decrypt only in game and apply per-user allowlist. <=128 KiB for all account tables.
PREPARE Q_Restore(uuid) AS SELECT * FROM tables WHERE table_id=$1;
PREPARE Q_Replay(uuid,bigint) AS SELECT * FROM moves WHERE table_id=$1 AND version>$2 ORDER BY version LIMIT 256;
-- x-scenarios: S3,S4. Q_TakeOwnership: explicit fencing after previous owner fenced;
-- primary lock + owner_epoch increment. Not a Redis lock; DB unavailability pauses table.
PREPARE Q_TakeOwnership(uuid,text) AS UPDATE tables SET owner_epoch=owner_epoch+1,owner_id=$2 WHERE table_id=$1 RETURNING owner_epoch;

-- coach, x-scenarios: S3,S5. Q_Context=Q_Progress + latest own dialogues.
PREPARE Q_Context(uuid) AS SELECT request_id,text_ciphertext,status FROM dialogues WHERE account_id=$1 ORDER BY created_at DESC LIMIT 8;
-- Q_DialogueStart before inference; same request_id/body_hash attaches, no second GPU call.
PREPARE Q_DialogueStart(uuid,uuid,uuid,bigint,bytea) AS INSERT INTO dialogues VALUES($1,$2,$3,$4,$5,'running',''::bytea,now(),now());
PREPARE Q_DialogueFinish(uuid,text,bytea) AS UPDATE dialogues SET status=$2,text_ciphertext=$3,updated_at=now() WHERE request_id=$1 AND status='running';

-- worker, x-scenarios: S3,S5. Claim oldest per table; batch <=100;
-- release DB transaction BEFORE Kafka call, lease 2s; stale publishers can duplicate.
PREPARE Q_ClaimOutbox AS
 WITH picked AS (SELECT o.event_id FROM outbox o WHERE published_at IS NULL
 AND (lease_until IS NULL OR lease_until<now())
 AND NOT EXISTS(SELECT 1 FROM outbox p WHERE p.table_id=o.table_id AND p.table_sequence<o.table_sequence AND p.published_at IS NULL)
 ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED)
 UPDATE outbox SET lease_until=now()+interval '2 seconds' WHERE event_id IN(SELECT event_id FROM picked) RETURNING *;
PREPARE Q_AckOutbox(uuid[]) AS UPDATE outbox SET published_at=COALESCE(published_at,now()),lease_until=NULL WHERE event_id=ANY($1);
-- Q_Project: BEGIN; inbox insert; if conflict skip projection; read closed hand,
-- produce <=6 distinct allowed views; Q_ProjectRow; COMMIT, then commit Kafka offset.
PREPARE Q_Inbox(uuid) AS INSERT INTO inbox(event_id) VALUES($1) ON CONFLICT DO NOTHING RETURNING event_id;
PREPARE Q_ClosedHand(uuid) AS SELECT * FROM hands WHERE hand_id=$1;
PREPARE Q_ProjectRow(uuid,uuid,timestamptz,jsonb) AS INSERT INTO hand_history VALUES($1,$2,$3,$4,now()) ON CONFLICT DO NOTHING;
-- Q_Retention: daily bounded batches, actual cutoff in worker. Financial/audit >=365d,
-- history >=90d, dialogues 30d, backups 35d. Parent rows cannot be removed while referenced.
PREPARE Q_Retention(timestamptz) AS DELETE FROM dialogues WHERE request_id IN(SELECT request_id FROM dialogues WHERE created_at<$1 LIMIT 1000);
-- Backup streaming is PostgreSQL replication protocol BASE_BACKUP/START_REPLICATION,
-- not fake SQL. Details and rates are in object-store.md and report links 14/15.

-- SQLSTATE policy: 40001/40P01 => rollback and retry entire idempotent transaction
-- only where BUDGET allows; 08006/57014 => outcome may be unknown, replay same key.
-- 23505 => inspect existing key, no unconditional retry; 23503/23514/22xxx => reject.
-- This schema does not implement the poker engine, transactions or access policies.
-- No user input may execute these PREPARE statements directly. Parameter binding only.
