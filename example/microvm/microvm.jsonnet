local must_env = std.native('must_env');
local caller_identity = std.native('caller_identity');

{
  Name: 'sample',
  BaseImageArn: 'arn:aws:lambda:ap-northeast-1:aws:microvm-image:al2023-1',
  BuildRoleArn: 'arn:aws:iam::' + caller_identity().Account + ':role/LambdaMicroVMBuildRole',
  CodeArtifact: {
    uri: 's3://' + must_env('S3_BUCKET') + '/lamvmgr-example-target/app.zip',
  },
  Hooks: {
    Port: 9000,
    MicrovmImageHooks: {
      Ready: 'ENABLED',
      ReadyTimeoutInSeconds: 30,
    },
    MicrovmHooks: {
      Run: 'ENABLED',
      RunTimeoutInSeconds: 5,
      Suspend: 'ENABLED',
      SuspendTimeoutInSeconds: 5,
      Resume: 'ENABLED',
      ResumeTimeoutInSeconds: 5,
      Terminate: 'ENABLED',
      TerminateTimeoutInSeconds: 5,
    },
  },
  Tags: {
    'lamvmgr:trigger': 'http',
    'lamvmgr:probe': '/ping',
    'lamvmgr:idle-timeout': '2m',
    'lamvmgr:max-concurrency': '100',
  },
}
