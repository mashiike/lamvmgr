local caller_identity = std.native('caller_identity');
local account = caller_identity().Account;

{
  FunctionName: 'lamvmgr-example',
  Description: 'lamvmgr (probe-based idle detection demo)',
  Architectures: ['arm64'],
  Handler: 'bootstrap',
  Runtime: 'provided.al2023',
  Role: 'arn:aws:iam::' + account + ':role/lamvmgr-example-function',
  MemorySize: 128,
  Timeout: 120,
  Environment: {
    Variables: {
      LAMVMGR_DOMAIN_SUFFIX: 'lamvmgr.test',
      LAMVMGR_SCHEDULER_ROLE_ARN: 'arn:aws:iam::' + account + ':role/lamvmgr-example-scheduler',
      LAMVMGR_LOG_LEVEL: 'debug',
    },
  },
}
