local caller_identity = std.native('caller_identity');
{
  IngressNetworkConnectors: [
    'arn:aws:lambda:ap-northeast-1:aws:network-connector:aws-network-connector:HTTP_INGRESS',
    'arn:aws:lambda:ap-northeast-1:aws:network-connector:aws-network-connector:SHELL_INGRESS',
  ],
  EgressNetworkConnectors: [
    'arn:aws:lambda:ap-northeast-1:aws:network-connector:aws-network-connector:INTERNET_EGRESS',
  ],
  ExecutionRoleArn: 'arn:aws:iam::' + caller_identity().Account + ':role/AWSLambdaBasicExecutionRole',
  IdlePolicy: {
    AutoResumeEnabled: false,
    MaxIdleDurationSeconds: 60,
    SuspendedDurationSeconds: 1,
  },
}
