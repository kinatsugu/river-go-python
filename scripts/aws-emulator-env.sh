# AWS Emulator に向けて AWS SDK を動かすための環境変数です。
# 使い方: エミュレーターを起動してから `. scripts/aws-emulator-env.sh`
# 本物の AWS の認証情報が残っていると、そちらが使われてしまうので消しておきます。
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE

port="${AWS_EMULATOR_PORT:-9297}"
dir="$HOME/.aws/emulator/$port"
export AWS_ENDPOINT_URL="https://127.0.0.1:$port"
export AWS_SHARED_CREDENTIALS_FILE="$dir/emulator_credentials"
export AWS_CONFIG_FILE="$dir/config"
export AWS_CA_BUNDLE="$dir/ca.pem"
export AWS_EC2_METADATA_DISABLED=true
export AWS_DISABLE_HOST_PREFIX_INJECTION=true
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
