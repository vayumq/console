# Mockups

Three visual directions for the main screens (overview, topic list, topic messages), as static HTML
with made-up data (`data.js`). Each PNG stacks the three screens at 1440×900.

* `a-ledger.png`: top navigation, hairline rules, numbers like a printed statement.
* `b-pane.png`: sidebar with keyboard hints, dense mono rows, pager-style message detail.
* `c-instrument.png`: big figures with traces, messages shown as JSON fields.

Fonts are not committed (General Sans's licence forbids redistribution from a repository). To
re-render, put `GeneralSans-{Regular,Medium,Semibold}.woff2` and
`dm-mono-latin-{400,500}-normal.woff2` in `fonts/`, then:

    for f in a-ledger b-pane c-instrument; do
      npx -y playwright@1.65.2 screenshot --channel chrome --full-page \
        --viewport-size=1440,900 --wait-for-timeout=500 "file://$PWD/$f.html" $f.png
    done
