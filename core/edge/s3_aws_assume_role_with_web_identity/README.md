# S3 AWS Assume Role With Web Identity

This edge test case is for AWS s3 services that authed by `Assume Role With Web Identity`.

For setup, please configure bucket and OIDC correctly, for example:

```yaml
- uses: actions/github-script@v7
  id: id-token
  with:
    script: return await core.getIDToken("sts.amazonaws.com")
    result-encoding: string
- name: Write ID token to file
  env:
    WEB_IDENTITY_TOKEN: ${{ steps.id-token.outputs.result }}
  run: |
    token_file=$(mktemp "$RUNNER_TEMP/opendal-web-identity.XXXXXX")
    printf '%s' "$WEB_IDENTITY_TOKEN" > "$token_file"
    printf 'AWS_WEB_IDENTITY_TOKEN_FILE=%s\n' "$token_file" >> "$GITHUB_ENV"
```

Set `AWS_ROLE_ARN` for the test step. The write step sets
`AWS_WEB_IDENTITY_TOKEN_FILE` for subsequent steps in the job.

