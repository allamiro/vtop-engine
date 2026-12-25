# The alert rules pass their tests, and the tests of the new ones can fail.
set -uo pipefail
R=observability/prometheus/vtop-rules.yaml
promtool() {
  docker run --rm --network none -v "$PWD/observability/prometheus:/rules:ro" -w /rules --entrypoint promtool "$PROMETHEUS_IMAGE" "$@" 2>&1
}
bad=0
promtool check rules vtop-rules.yaml || bad=1
promtool test rules tests/vtop-rules.test.yaml || bad=1
without() { # name, sed expression, alert whose test must fail
  sed -i "$2" $R
  test -n "$(git diff $R)" || { echo "NOTHING CHANGED: $1"; bad=1; }
  if promtool test rules tests/vtop-rules.test.yaml > out.txt; then
    echo "PASSES WITHOUT: $1"; bad=1
  else
    grep -q "$3" out.txt && echo "ok: fails without: $1"
  fi
  git checkout -q -- $R
}
without 'the 75 percent' 's/(vtop_broker_journal_fill_ratio) > 0.75$/(vtop_broker_journal_fill_ratio) > 2/' VtopJournalNearlyFull
without 'the bound' 's/(vtop_broker_journal_fill_ratio) > 0.75$/(vtop_broker_journal_fill_ratio) > 0.7/' VtopJournalNearlyFull
without 'the 14 days' 's/ < 14 \* 86400$/ < 0/' VtopCertificateEndsSoon
without 'the 2 days' 's/ < 2 \* 86400$/ < 0/' VtopCertificateEnding
without 'only a certificate it shows' 's/{part="cert"}) - time/) - time/' VtopCertificateEnding
exit $bad
