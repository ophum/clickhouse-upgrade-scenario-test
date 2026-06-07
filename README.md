# ClickHouse Upgrade Scenario Test

ClickHouse のアップグレードや再起動シナリオをローカルで検証するためのリポジトリです。

- ClickHouse server 2台
- ClickHouse Keeper 3台
- 1 shard / 2 replicas

このリポジトリでは Docker Compose は使いません。Go プログラムが `docker run` を直接実行して、Docker network、volume、container を作成します。

## 必要なもの

- Go
- Docker

## 起動

```sh
go run .
```

このコマンドで Docker network、volume、Keeper container、ClickHouse server container を作成します。ClickHouse server を起動する前に、Keeper が正常に動作していることを確認します。

公開されるポート:

- `clickhouse-01`: `localhost:8123` / `localhost:9000`
- `clickhouse-02`: `localhost:8124` / `localhost:9001`

使用する ClickHouse image を変更する場合:

```sh
CLICKHOUSE_IMAGE=clickhouse/clickhouse-server:25.3 go run .
```

バージョン変更シナリオで使用する upgrade 先 image を変更する場合:

```sh
CLICKHOUSE_UPGRADE_IMAGE=clickhouse/clickhouse-server:26.3 go run .
```

## 停止と削除

```sh
go run . down
```

テスト用に作成した container、Docker volume、Docker network を削除します。

## 初期データ

`fixtures/events.tsv` には `upgrade_test.events` に投入する決定的な初期データが入っています。

再生成する場合:

```sh
go run . generate-fixtures
```

起動するたびに、テーブル作成後 `fixtures/events.tsv` を `upgrade_test.events` に INSERT します。

## シナリオ

現在は以下のシナリオを順番に実行します。

- 10 worker で 10秒間 INSERT する。
- INSERT しながら `clickhouse-01` を再作成し、起動を待ってから `clickhouse-02` を再作成する。
- INSERT しながら `keeper-01`、`keeper-02`、`keeper-03` を1台ずつ再作成する。
- INSERT しながら `clickhouse-01`、`clickhouse-02` を upgrade 先 image で1台ずつ再作成する。
- INSERT しながら `keeper-01`、`keeper-02`、`keeper-03` を upgrade 先 image で1台ずつ再作成する。

container の再作成では `docker stop --timeout 60` で graceful stop し、container を削除して、5秒待ってから再起動します。

INSERT の latency は count、min、max、avg を出力します。retry 回数も出力します。

ClickHouse server と Keeper のログは stdout/stderr に出力されるため、`docker logs` で確認できます。

## テスト用テーブル

```sql
CREATE DATABASE IF NOT EXISTS upgrade_test ON CLUSTER replicated_cluster;

CREATE TABLE IF NOT EXISTS upgrade_test.events ON CLUSTER replicated_cluster
(
    id UInt64,
    created_at DateTime DEFAULT now(),
    message String
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/upgrade_test/events', '{replica}')
ORDER BY id;
```
