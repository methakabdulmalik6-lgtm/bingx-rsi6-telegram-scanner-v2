# BingX RSI 6 Scanner V2

P18.3: crypto USDT perpetual candidates (status 1), 1h only, RSI 6, LONG <= 5, SHORT >= 98. Known TradFi and unresolved contracts excluded. Classification is provisional; status 25 remains separately audited. Historical daily/metal tools remain for regression only. P18 workflow runs crypto-hourly mode.

Production remains disabled. No historical state reset. Chart parity, strict production history and live delivery require further validation.

The P18.3 coverage workflow also runs on pushes to the dedicated P18.3 branch only, with read-only permissions and no production secrets. It gates live public-market reads on the offline regression suite.
