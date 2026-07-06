# example


lamvmgrのターゲットを[kayac/lamvms](https://github.com/kayac/lamvms) でデプロイする、動作確認用のダミーターゲット MicroVM。lamvmgr の管理対象になり得る最小の worker を実機に立て、ローカルから接続できることを確認するためのものです。

- `microvm.jsonnet` — `CreateMicrovmImage` に対応する定義。lamvms を使う上で最低限必須なのはこのファイルだけ
- `run.jsonnet` — `RunMicrovm` に対応する定義。省略するとネットワークコネクタなし(`ImageIdentifier` のみの最小構成)で起動され外から到達できなくなるため、ここでは `HTTP_INGRESS` / `SHELL_INGRESS` を有効にするために用意している
- `Dockerfile` / `app.js` — 中身は疎通確認用のダミー実装(任意のパスへの GET に `{"status":"ok","path":...}` を返すだけ)

## 前提

- [aqua](https://aquaproj.github.io/) 導入済み
- MicroVM イメージをビルドする S3 バケット(環境変数 `S3_BUCKET` ) と `LambdaBuildRoleArn`(microvm.jsonnet 中の MicroVMをビルドするときのロール)を用意済み
- `AWS_REGION=ap-northeast-1`(各 ARN のリージョンをこれに合わせているため)

## デプロイ

```bash
export S3_BUCKET=<your-bucket>
aqua exec -- lamvms deploy --microvm microvm.jsonnet
```

## ローカルからこのターゲットに繋いでみる

lamvmgr を起動する

```bash
$ go run ../cmd/lamvmgr/main.go --log-level debug --domain-suffix lamvmgr.test 
```

接続する
```
$ curl -H "Host: sample.lamvmgr.test" http://localhost:8080/ -v
```
