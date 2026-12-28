# Changelog

## [1.3.6](https://github.com/j2h4u/omi-collector/compare/v1.3.5...v1.3.6) (2026-12-28)


### Fixes

* expire verified diagnostic copies after 72 hours ([f02fe26](https://github.com/j2h4u/omi-collector/commit/f02fe261f3e416cc501ea13697119e2c91a68e37))
* recover audio across interrupted pendant transfers ([f02fe26](https://github.com/j2h4u/omi-collector/commit/f02fe261f3e416cc501ea13697119e2c91a68e37))


### Documentation

* separate device validation from the merge workflow ([f02fe26](https://github.com/j2h4u/omi-collector/commit/f02fe261f3e416cc501ea13697119e2c91a68e37))


### Tests

* keep expensive audio and packaging checks in the full suite ([f02fe26](https://github.com/j2h4u/omi-collector/commit/f02fe261f3e416cc501ea13697119e2c91a68e37))

## [1.3.5](https://github.com/j2h4u/omi-collector/compare/v1.3.4...v1.3.5) (2026-12-28)


### CI

* align collector QA tooling with the service template ([#445](https://github.com/j2h4u/omi-collector/issues/445)) ([d36da79](https://github.com/j2h4u/omi-collector/commit/d36da79841a0f5d3535b352fe5041aaf4e73c96f))

## [1.3.4](https://github.com/j2h4u/omi-collector/compare/v1.3.3...v1.3.4) (2026-12-28)


### Fixes

* validate clone reports from PySCN 1.34.0 ([d3800f6](https://github.com/j2h4u/omi-collector/commit/d3800f6a36f192b6d98de77caacb789b2748e96b))


### Maintenance

* **deps:** update six Python development dependencies ([d3800f6](https://github.com/j2h4u/omi-collector/commit/d3800f6a36f192b6d98de77caacb789b2748e96b))

## [1.3.3](https://github.com/j2h4u/omi-collector/compare/v1.3.2...v1.3.3) (2026-12-28)


### Maintenance

* **deps:** bump python from 3.14-slim to 3.15-slim in the docker-images group ([#440](https://github.com/j2h4u/omi-collector/issues/440)) ([f9f797f](https://github.com/j2h4u/omi-collector/commit/f9f797f0e2b76ec362254ff65bc29006e33e2a00))
* **deps:** bump the github-actions group with 2 updates ([#441](https://github.com/j2h4u/omi-collector/issues/441)) ([9627b10](https://github.com/j2h4u/omi-collector/commit/9627b10c79c752e5aa30162d802336662b92b6c7))

## [1.3.2](https://github.com/j2h4u/omi-collector/compare/v1.3.1...v1.3.2) (2026-12-26)


### Build

* **deps:** bump python:3.14-slim to the current image ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))
* pin the build requirements ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))


### Maintenance

* ignore the legacy clone report directory and run CodeQL monthly ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))
* **lint:** move preview complexity and print rules into the config ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))


### CI

* **release:** bound PR titles and accept Dependabot scopes ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))


### Documentation

* record template parity and repair stale recipe names ([360d956](https://github.com/j2h4u/omi-collector/commit/360d9565043d3e114ad043f48f5b6c853574fcbb))

## [1.3.1](https://github.com/j2h4u/omi-collector/compare/v1.3.0...v1.3.1) (2026-12-25)


### Fixes

* **observability:** keep quality metrics warnings readable in the journal ([ae3c34a](https://github.com/j2h4u/omi-collector/commit/ae3c34a4cca282cd7f18a7e712672993cae1fca0))
* **presence:** evaluate scan silence while an incident write retry is pending ([ae3c34a](https://github.com/j2h4u/omi-collector/commit/ae3c34a4cca282cd7f18a7e712672993cae1fca0))
* **presence:** keep a cancellation that arrives during a failing owned incident write ([ae3c34a](https://github.com/j2h4u/omi-collector/commit/ae3c34a4cca282cd7f18a7e712672993cae1fca0))


### Tests

* keep the mutation-scope socket directory short enough for a Unix socket ([ae3c34a](https://github.com/j2h4u/omi-collector/commit/ae3c34a4cca282cd7f18a7e712672993cae1fca0))
* wait for publication readiness without a 2 s wall-clock bound ([ae3c34a](https://github.com/j2h4u/omi-collector/commit/ae3c34a4cca282cd7f18a7e712672993cae1fca0))

## [1.3.0](https://github.com/j2h4u/omi-collector/compare/v1.2.13...v1.3.0) (2026-12-25)


### Features

* **presence:** make the scan cadence configurable and scan continuously by default ([#434](https://github.com/j2h4u/omi-collector/issues/434)) ([be23366](https://github.com/j2h4u/omi-collector/commit/be23366f5aee6227b5f2362676d17a553993f92f))

## [1.2.13](https://github.com/j2h4u/omi-collector/compare/v1.2.12...v1.2.13) (2026-12-25)


### Fixes

* **presence:** recycle a silent discovery session once per episode ([#432](https://github.com/j2h4u/omi-collector/issues/432)) ([fddb6f7](https://github.com/j2h4u/omi-collector/commit/fddb6f7e094fa96a352f0fd4f5470df86102c164))

## [1.2.12](https://github.com/j2h4u/omi-collector/compare/v1.2.11...v1.2.12) (2026-12-25)


### Fixes

* **presence:** join a slow scanner start before cancelling it ([#429](https://github.com/j2h4u/omi-collector/issues/429)) ([ece442c](https://github.com/j2h4u/omi-collector/commit/ece442ce7b9a46dcda037eb56079721ddf74116a))


### CI

* **qa:** give the full-suite gate a realistic time budget ([#430](https://github.com/j2h4u/omi-collector/issues/430)) ([d4e7211](https://github.com/j2h4u/omi-collector/commit/d4e7211e57fac7fef1e0ced2dec518b15e10f3af))

## [1.2.11](https://github.com/j2h4u/omi-collector/compare/v1.2.10...v1.2.11) (2026-12-24)


### Documentation

* describe duty-cycled scanning and the rejected-stop hazard ([#427](https://github.com/j2h4u/omi-collector/issues/427)) ([b219b92](https://github.com/j2h4u/omi-collector/commit/b219b9248a69dc9d76e635abe258f1f9eaceaec1))

## [1.2.10](https://github.com/j2h4u/omi-collector/compare/v1.2.9...v1.2.10) (2026-12-22)


### Tests

* relax timing-sensitive waits so busy hosts do not fail them ([54c3120](https://github.com/j2h4u/omi-collector/commit/54c312028df13d944e4580a6e08e5ce3ceb0149d))

## [1.2.9](https://github.com/j2h4u/omi-collector/compare/v1.2.8...v1.2.9) (2026-12-21)


### Tests

* wait for blocked finalizer callback before child exit ([530eb5d](https://github.com/j2h4u/omi-collector/commit/530eb5d71ef0586691bebc68bb4bb4af88184461))

## [1.2.8](https://github.com/j2h4u/omi-collector/compare/v1.2.7...v1.2.8) (2026-12-21)


### Tests

* remove source-scanning private import test ([#420](https://github.com/j2h4u/omi-collector/issues/420)) ([2dc06aa](https://github.com/j2h4u/omi-collector/commit/2dc06aaac70c294973ec717d09abb2d5ee409a0e))

## [1.2.7](https://github.com/j2h4u/omi-collector/compare/v1.2.6...v1.2.7) (2026-12-21)


### Refactoring

* remove private cross-module imports ([#418](https://github.com/j2h4u/omi-collector/issues/418)) ([78018bb](https://github.com/j2h4u/omi-collector/commit/78018bb8ba84f96ecc2164447b00f25ff89e249c))

## [1.2.6](https://github.com/j2h4u/omi-collector/compare/v1.2.5...v1.2.6) (2026-12-21)


### Performance

* **qa:** switch default coverage engine to sysmon ([#416](https://github.com/j2h4u/omi-collector/issues/416)) ([f9e450e](https://github.com/j2h4u/omi-collector/commit/f9e450e3463afbed04d554ce08ebf6d0309a6047))

## [1.2.5](https://github.com/j2h4u/omi-collector/compare/v1.2.4...v1.2.5) (2026-12-21)


### Maintenance

* **deps:** bump the python-minor-patch group across 1 directory with 6 updates ([e6e2c5f](https://github.com/j2h4u/omi-collector/commit/e6e2c5fb089cbd231f2a4bf888d008bf9e4d96b5))
* **deps:** update pinned jscpd contract version to 5.4.4 ([e6e2c5f](https://github.com/j2h4u/omi-collector/commit/e6e2c5fb089cbd231f2a4bf888d008bf9e4d96b5))

## [1.2.4](https://github.com/j2h4u/omi-collector/compare/v1.2.3...v1.2.4) (2026-12-21)


### Maintenance

* **deps:** bump the github-actions group with 4 updates ([#411](https://github.com/j2h4u/omi-collector/issues/411)) ([11d84bf](https://github.com/j2h4u/omi-collector/commit/11d84bf48cb71daa75b6a84709183558f03e81c4))

## [1.2.3](https://github.com/j2h4u/omi-collector/compare/v1.2.2...v1.2.3) (2026-12-21)


### Refactoring

* **capture:** simplify high-complexity hotspots and break import cycles ([#410](https://github.com/j2h4u/omi-collector/issues/410)) ([65bbeb4](https://github.com/j2h4u/omi-collector/commit/65bbeb434caa332176f840f7d22e5a5a964ec65e))

## [1.2.2](https://github.com/j2h4u/omi-collector/compare/v1.2.1...v1.2.2) (2026-12-20)


### Maintenance

* adopt grouped gate/check/report Justfile recipes from template ([#408](https://github.com/j2h4u/omi-collector/issues/408)) ([0b78387](https://github.com/j2h4u/omi-collector/commit/0b78387e233c21855712df1bdb96e4fc61402eba))

## [1.2.1](https://github.com/j2h4u/omi-collector/compare/v1.2.0...v1.2.1) (2026-12-20)


### Fixes

* allow observation commit_tail beyond committed_count within bound leg ([#406](https://github.com/j2h4u/omi-collector/issues/406)) ([55a2016](https://github.com/j2h4u/omi-collector/commit/55a2016b2761335e09c962539c618a1810cf908b))

## [1.2.0](https://github.com/j2h4u/omi-collector/compare/v1.1.36...v1.2.0) (2026-12-14)


### Features

* apply 72h retention expiry to settled framing quarantine payloads ([#404](https://github.com/j2h4u/omi-collector/issues/404)) ([4ab4558](https://github.com/j2h4u/omi-collector/commit/4ab455896186b739dd9d4c9dc7790096e399a7f0))

## [1.1.36](https://github.com/j2h4u/omi-collector/compare/v1.1.35...v1.1.36) (2026-12-14)


### Fixes

* unblock live handoff past settled framing quarantine and empty historical custody ([#402](https://github.com/j2h4u/omi-collector/issues/402)) ([0267930](https://github.com/j2h4u/omi-collector/commit/0267930f469085ab92d288849f94206f4c56a41b))


### Maintenance

* **deps:** bump the python-minor-patch group across 1 directory with 3 updates ([#400](https://github.com/j2h4u/omi-collector/issues/400)) ([a0f4e6d](https://github.com/j2h4u/omi-collector/commit/a0f4e6d611d46aad1eb9a1becbb51524a894bb9c))

## [1.1.35](https://github.com/j2h4u/omi-collector/compare/v1.1.34...v1.1.35) (2026-12-14)


### Maintenance

* **deps:** bump the github-actions group across 1 directory with 5 updates ([#399](https://github.com/j2h4u/omi-collector/issues/399)) ([0918604](https://github.com/j2h4u/omi-collector/commit/0918604ea3455d52e83d0c3a894ef603bb08bf3b))


### Refactoring

* stratified design waves 1-4, BLE scan duty-cycling, and QA sync ([#398](https://github.com/j2h4u/omi-collector/issues/398)) ([1e8f9f1](https://github.com/j2h4u/omi-collector/commit/1e8f9f1eae7fc0fe321bf2e652bbd6a300e95a39))

## [1.1.34](https://github.com/j2h4u/omi-collector/compare/v1.1.33...v1.1.34) (2026-12-05)


### Fixes

* report live transfer progress when status database is busy ([7bb6fb5](https://github.com/j2h4u/omi-collector/commit/7bb6fb5a90df0323ed38b3b5a99ed5fe87e79dd7))

## [1.1.33](https://github.com/j2h4u/omi-collector/compare/v1.1.32...v1.1.33) (2026-12-05)


### Fixes

* **deps:** upgrade Bleak to 3.1.0 ([3c6f0a0](https://github.com/j2h4u/omi-collector/commit/3c6f0a0b642697942f1ca5e42afd416adeb198ca))


### Maintenance

* **deps:** refresh clone tools and test dependencies ([3c6f0a0](https://github.com/j2h4u/omi-collector/commit/3c6f0a0b642697942f1ca5e42afd416adeb198ca))


### Tests

* **cli:** keep version flag help accurate ([3c6f0a0](https://github.com/j2h4u/omi-collector/commit/3c6f0a0b642697942f1ca5e42afd416adeb198ca))

## [1.1.32](https://github.com/j2h4u/omi-collector/compare/v1.1.31...v1.1.32) (2026-12-05)


### Fixes

* **ble:** record bounded probe evidence ([a6927ad](https://github.com/j2h4u/omi-collector/commit/a6927adece1b952d1dd5a616970e2b2620ff8577))
* **capture:** isolate late sources at the publication frontier ([a6927ad](https://github.com/j2h4u/omi-collector/commit/a6927adece1b952d1dd5a616970e2b2620ff8577))
* **capture:** preserve accepted audio through quarantine expiry ([a6927ad](https://github.com/j2h4u/omi-collector/commit/a6927adece1b952d1dd5a616970e2b2620ff8577))
* **status:** avoid repeated state reads ([a6927ad](https://github.com/j2h4u/omi-collector/commit/a6927adece1b952d1dd5a616970e2b2620ff8577))

## [1.1.31](https://github.com/j2h4u/omi-collector/compare/v1.1.30...v1.1.31) (2026-12-05)


### Fixes

* **qa:** match exact Coverage.py function identities ([3cb42f7](https://github.com/j2h4u/omi-collector/commit/3cb42f7d22d4595c64961a20b8d1bc91b3ed2175))


### Maintenance

* **deps:** update isolated QA tools ([3cb42f7](https://github.com/j2h4u/omi-collector/commit/3cb42f7d22d4595c64961a20b8d1bc91b3ed2175))

## [1.1.30](https://github.com/j2h4u/omi-collector/compare/v1.1.29...v1.1.30) (2026-12-05)


### Fixes

* **test:** start shutdown observer checks without fork ([#384](https://github.com/j2h4u/omi-collector/issues/384)) ([e9bd0d2](https://github.com/j2h4u/omi-collector/commit/e9bd0d29d034cc9b37d53100c6d633292b136f99))

## [1.1.29](https://github.com/j2h4u/omi-collector/compare/v1.1.28...v1.1.29) (2026-12-05)


### Fixes

* **ci:** run original release PR checks before merging ([#382](https://github.com/j2h4u/omi-collector/issues/382)) ([39dee81](https://github.com/j2h4u/omi-collector/commit/39dee819ca7d024bb5851ea7916672e45673fc7f))

## [1.1.28](https://github.com/j2h4u/omi-collector/compare/v1.1.27...v1.1.28) (2026-12-05)


### Fixes

* **ci:** merge attested release pull requests directly ([#379](https://github.com/j2h4u/omi-collector/issues/379)) ([1c631d3](https://github.com/j2h4u/omi-collector/commit/1c631d3c378c7337657d0f90f491bc5c46ed447b))

## [1.1.27](https://github.com/j2h4u/omi-collector/compare/v1.1.26...v1.1.27) (2026-12-04)


### Fixes

* **ci:** keep pull request dependency snapshots off main ([#377](https://github.com/j2h4u/omi-collector/issues/377)) ([ae19462](https://github.com/j2h4u/omi-collector/commit/ae194626d02fca5da7f629fa80caccbc90da57fa))

## [1.1.26](https://github.com/j2h4u/omi-collector/compare/v1.1.25...v1.1.26) (2026-12-04)


### Maintenance

* **deps:** update development filelock to 4.3.3 ([#375](https://github.com/j2h4u/omi-collector/issues/375)) ([ed10caa](https://github.com/j2h4u/omi-collector/commit/ed10caa40844d8b3ffa057414d6b6ba1cab8beab))

## [1.1.25](https://github.com/j2h4u/omi-collector/compare/v1.1.24...v1.1.25) (2026-12-04)


### Maintenance

* **qa:** enforce locked smoke dependencies and exact CI results ([#373](https://github.com/j2h4u/omi-collector/issues/373)) ([3492eba](https://github.com/j2h4u/omi-collector/commit/3492eba9bf58d274bbbd46467e69507f8be01718))

## [1.1.24](https://github.com/j2h4u/omi-collector/compare/v1.1.23...v1.1.24) (2026-12-04)


### Refactoring

* remove unused ready bundle hash validator ([#371](https://github.com/j2h4u/omi-collector/issues/371)) ([5c3f93c](https://github.com/j2h4u/omi-collector/commit/5c3f93cc0d15dd97c9d9f576f22b17fe44fc56bb))

## [1.1.23](https://github.com/j2h4u/omi-collector/compare/v1.1.22...v1.1.23) (2026-12-04)


### Refactoring

* remove unused ready bundle UTC validators ([#369](https://github.com/j2h4u/omi-collector/issues/369)) ([08c4e1e](https://github.com/j2h4u/omi-collector/commit/08c4e1eaaed2ba131e9048893f3f5e68f81c2104))

## [1.1.22](https://github.com/j2h4u/omi-collector/compare/v1.1.21...v1.1.22) (2026-12-04)


### Maintenance

* **deps:** bump the github-actions group with 3 updates ([#366](https://github.com/j2h4u/omi-collector/issues/366)) ([7289ad0](https://github.com/j2h4u/omi-collector/commit/7289ad0d2f2157f8ba9ac73b94936ad907be5a72))

## [1.1.21](https://github.com/j2h4u/omi-collector/compare/v1.1.20...v1.1.21) (2026-11-24)


### Fixes

* preserve publication rejection and status timing diagnostics ([#364](https://github.com/j2h4u/omi-collector/issues/364)) ([6ede742](https://github.com/j2h4u/omi-collector/commit/6ede74215056023b5d6a9785f8298f2d6e76f759))

## [1.1.20](https://github.com/j2h4u/omi-collector/compare/v1.1.19...v1.1.20) (2026-11-24)


### Maintenance

* **deps:** bump the github-actions group across 1 directory with 3 updates ([#351](https://github.com/j2h4u/omi-collector/issues/351)) ([f167f23](https://github.com/j2h4u/omi-collector/commit/f167f239fdbfc141da3f893fd8a7ab00ba67df79))

## [1.1.19](https://github.com/j2h4u/omi-collector/compare/v1.1.18...v1.1.19) (2026-11-24)


### Fixes

* resume interrupted pendant reads before capturing newer audio ([#361](https://github.com/j2h4u/omi-collector/issues/361)) ([5fa2958](https://github.com/j2h4u/omi-collector/commit/5fa29582d38b9d39e37be670495b57c221e55f8a))

## [1.1.18](https://github.com/j2h4u/omi-collector/compare/v1.1.17...v1.1.18) (2026-11-24)


### Fixes

* avoid writer startup audit in device status ([#359](https://github.com/j2h4u/omi-collector/issues/359)) ([122f700](https://github.com/j2h4u/omi-collector/commit/122f7003d89b40dbae29c99f6a9e0264321687b9))

## [1.1.17](https://github.com/j2h4u/omi-collector/compare/v1.1.16...v1.1.17) (2026-11-24)


### Fixes

* show saved records from unfinished pendant download ([#357](https://github.com/j2h4u/omi-collector/issues/357)) ([62d5f28](https://github.com/j2h4u/omi-collector/commit/62d5f285ffd1d8d7f6ab562b4fad5556a6381c15))

## [1.1.16](https://github.com/j2h4u/omi-collector/compare/v1.1.15...v1.1.16) (2026-11-23)


### Fixes

* retire verified recovered audio after acknowledgement ([#355](https://github.com/j2h4u/omi-collector/issues/355)) ([c2a9e3a](https://github.com/j2h4u/omi-collector/commit/c2a9e3af829175387f4dc4b962bbbe6f7689fc3a))

## [1.1.15](https://github.com/j2h4u/omi-collector/compare/v1.1.14...v1.1.15) (2026-11-23)


### Fixes

* preserve audio order through interrupted pendant downloads ([#353](https://github.com/j2h4u/omi-collector/issues/353)) ([1de969c](https://github.com/j2h4u/omi-collector/commit/1de969cbd055a53401df89b0766a20063c1d2367))
* publish complete audio with retained partial tails ([#354](https://github.com/j2h4u/omi-collector/issues/354)) ([31549d8](https://github.com/j2h4u/omi-collector/commit/31549d818513a8fb05febe0c6803214b742bc390))
* run one stopped-service integrity scan for current SQLite state ([5a16eee](https://github.com/j2h4u/omi-collector/commit/5a16eeeb5fd3f0a427f0ed9aa5f58c9b77ab3ce3))
* use host wall time for pendant clock correction ([5a16eee](https://github.com/j2h4u/omi-collector/commit/5a16eeeb5fd3f0a427f0ed9aa5f58c9b77ab3ce3))

## [1.1.14](https://github.com/j2h4u/omi-collector/compare/v1.1.13...v1.1.14) (2026-11-15)


### Fixes

* keep pendant discovery continuous between GATT attempts ([e1cb03c](https://github.com/j2h4u/omi-collector/commit/e1cb03c97d72d29327a93d182dbdf682354a1283))
* name the BlueZ error behind scanner start and stop failures ([e1cb03c](https://github.com/j2h4u/omi-collector/commit/e1cb03c97d72d29327a93d182dbdf682354a1283))
* report scan silence after 15 seconds instead of 180 ([e1cb03c](https://github.com/j2h4u/omi-collector/commit/e1cb03c97d72d29327a93d182dbdf682354a1283))


### Refactoring

* move exception chain summaries into a leaf module ([e1cb03c](https://github.com/j2h4u/omi-collector/commit/e1cb03c97d72d29327a93d182dbdf682354a1283))

## [1.1.13](https://github.com/j2h4u/omi-collector/compare/v1.1.12...v1.1.13) (2026-11-15)


### Maintenance

* **deps:** bump the github-actions group with 3 updates ([#338](https://github.com/j2h4u/omi-collector/issues/338)) ([cbfbc20](https://github.com/j2h4u/omi-collector/commit/cbfbc20bc47eb7b19433d6357ec83c65bf0fcd6f))
* **deps:** bump the python-minor-patch group across 1 directory with 4 updates ([#342](https://github.com/j2h4u/omi-collector/issues/342)) ([273e1d2](https://github.com/j2h4u/omi-collector/commit/273e1d27eaa0a7f1e236402ed2775563c9390e38))

## [1.1.12](https://github.com/j2h4u/omi-collector/compare/v1.1.11...v1.1.12) (2026-11-10)


### Fixes

* retain ownership of pending BLE scan startup ([#340](https://github.com/j2h4u/omi-collector/issues/340)) ([b2b308b](https://github.com/j2h4u/omi-collector/commit/b2b308bd47fdbec16bd1927a5ff8e2dc5639f3cb))

## [1.1.11](https://github.com/j2h4u/omi-collector/compare/v1.1.10...v1.1.11) (2026-11-07)


### Documentation

* define current invariant contracts and measured verification scopes ([8bbab34](https://github.com/j2h4u/omi-collector/commit/8bbab34c5a8fe3561174d053bcb1563dfda0ef80))


### Tests

* enumerate bounded FSM safety and progress obligations ([8bbab34](https://github.com/j2h4u/omi-collector/commit/8bbab34c5a8fe3561174d053bcb1563dfda0ef80))
* generate durable effect failure and recovery scenarios ([8bbab34](https://github.com/j2h4u/omi-collector/commit/8bbab34c5a8fe3561174d053bcb1563dfda0ef80))

## [1.1.10](https://github.com/j2h4u/omi-collector/compare/v1.1.9...v1.1.10) (2026-11-07)


### Fixes

* bound unchanged publication work and continue independent quarantine recovery ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))
* preserve causal clock uncertainty and physical audio publication order ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))
* preserve committed retirement cleanup and external publication recovery ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))
* reclaim authorized storage independently of publication retries ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))
* restore marked temporary PHY settings before collector service readiness ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))
* serialize scan incident persistence and reject failed scanner recovery evidence ([f38abec](https://github.com/j2h4u/omi-collector/commit/f38abec16135063e84b5111c39cbd6bbccc369d4))

## [1.1.9](https://github.com/j2h4u/omi-collector/compare/v1.1.8...v1.1.9) (2026-11-07)


### Documentation

* establish agent architecture guidance ([#332](https://github.com/j2h4u/omi-collector/issues/332)) ([13bb89c](https://github.com/j2h4u/omi-collector/commit/13bb89cbc19b477d64e67ce240c5c94b0f19bc9b))

## [1.1.8](https://github.com/j2h4u/omi-collector/compare/v1.1.7...v1.1.8) (2026-11-06)


### Fixes

* align quality gates with updated development tools ([a04831f](https://github.com/j2h4u/omi-collector/commit/a04831f326a5bfb12d2a9f6df81f2f0bf509fcd1))


### Maintenance

* **deps-dev:** update development dependencies ([a04831f](https://github.com/j2h4u/omi-collector/commit/a04831f326a5bfb12d2a9f6df81f2f0bf509fcd1))

## [1.1.7](https://github.com/j2h4u/omi-collector/compare/v1.1.6...v1.1.7) (2026-11-06)


### Documentation

* define daily GitHub maintenance workflow ([#329](https://github.com/j2h4u/omi-collector/issues/329)) ([3928863](https://github.com/j2h4u/omi-collector/commit/3928863e6bae03fb024e336dc433c661982555f5))

## [1.1.6](https://github.com/j2h4u/omi-collector/compare/v1.1.5...v1.1.6) (2026-11-06)


### Fixes

* report recurring BLE scan failures ([#327](https://github.com/j2h4u/omi-collector/issues/327)) ([d9bf0c1](https://github.com/j2h4u/omi-collector/commit/d9bf0c1f78fa9c3ca99c06a46cdfc8bdd452fd55))


### Maintenance

* **deps:** bump python from `a2b82f3` to `cd89c30` in the docker-images group ([#324](https://github.com/j2h4u/omi-collector/issues/324)) ([5913590](https://github.com/j2h4u/omi-collector/commit/59135906b4d96b1b642b121a4a9b1e1d8795dadd))

## [1.1.5](https://github.com/j2h4u/omi-collector/compare/v1.1.4...v1.1.5) (2026-11-01)


### Refactoring

* strengthen quality checks and SQLite initialization ([#322](https://github.com/j2h4u/omi-collector/issues/322)) ([661bc4a](https://github.com/j2h4u/omi-collector/commit/661bc4a73ab33006bfa30556d4a078bb9418067e))

## [1.1.4](https://github.com/j2h4u/omi-collector/compare/v1.1.3...v1.1.4) (2026-11-01)


### Refactoring

* clarify quality metrics and presence handling ([#320](https://github.com/j2h4u/omi-collector/issues/320)) ([6806b71](https://github.com/j2h4u/omi-collector/commit/6806b71b6b2eb1b16a52d6394941fb2a8d33de6e))

## [1.1.3](https://github.com/j2h4u/omi-collector/compare/v1.1.2...v1.1.3) (2026-11-01)


### Fixes

* preserve fatal errors during quarantine cleanup ([#317](https://github.com/j2h4u/omi-collector/issues/317)) ([322f067](https://github.com/j2h4u/omi-collector/commit/322f0671c9d7d110ed1a7a3720751845094b707a))


### Documentation

* remove completed SQLite planning reviews ([465de07](https://github.com/j2h4u/omi-collector/commit/465de07ea6b9b7da6c4fdfed72aecfc54d243746))
* remove completed storage audit and plan ([465de07](https://github.com/j2h4u/omi-collector/commit/465de07ea6b9b7da6c4fdfed72aecfc54d243746))
* remove obsolete migration reports ([465de07](https://github.com/j2h4u/omi-collector/commit/465de07ea6b9b7da6c4fdfed72aecfc54d243746))
* remove superseded audit trackers ([465de07](https://github.com/j2h4u/omi-collector/commit/465de07ea6b9b7da6c4fdfed72aecfc54d243746))

## [1.1.2](https://github.com/j2h4u/omi-collector/compare/v1.1.1...v1.1.2) (2026-11-01)


### Fixes

* preserve fatal storage errors during capture and cleanup ([4c583ae](https://github.com/j2h4u/omi-collector/commit/4c583ae567f99e740b4c91a7c1621ba17a0b615c))
* resolve clock evidence consistently and report capture progress ([4c583ae](https://github.com/j2h4u/omi-collector/commit/4c583ae567f99e740b4c91a7c1621ba17a0b615c))
* retain publication custody while reducing repeated storage reads ([4c583ae](https://github.com/j2h4u/omi-collector/commit/4c583ae567f99e740b4c91a7c1621ba17a0b615c))
* verify deployment tag identity before installation ([4c583ae](https://github.com/j2h4u/omi-collector/commit/4c583ae567f99e740b4c91a7c1621ba17a0b615c))


### Refactoring

* remove unreachable ready-state transitions ([4c583ae](https://github.com/j2h4u/omi-collector/commit/4c583ae567f99e740b4c91a7c1621ba17a0b615c))

## [1.1.1](https://github.com/j2h4u/omi-collector/compare/v1.1.0...v1.1.1) (2026-11-01)


### Fixes

* identify BLE connection establishment and synchronization failures ([8d22698](https://github.com/j2h4u/omi-collector/commit/8d226981029e92dbde7e3576a649baa81df51c4d))


### Tests

* cover capture recovery boundaries and complete control requests ([8d22698](https://github.com/j2h4u/omi-collector/commit/8d226981029e92dbde7e3576a649baa81df51c4d))

## [1.1.0](https://github.com/j2h4u/omi-collector/compare/v1.0.1...v1.1.0) (2026-11-01)


### Features

* report observed BLE PHY and disconnect reasons in logs and status ([7509e9f](https://github.com/j2h4u/omi-collector/commit/7509e9fc24af6ebb174e0f4b0c7af3664cc81f4b))


### Fixes

* preserve atomic capture custody and bounded retirement ([7509e9f](https://github.com/j2h4u/omi-collector/commit/7509e9fc24af6ebb174e0f4b0c7af3664cc81f4b))


### CI

* enforce module boundaries and validate CRAP input ([7509e9f](https://github.com/j2h4u/omi-collector/commit/7509e9fc24af6ebb174e0f4b0c7af3664cc81f4b))


### Refactoring

* separate capture recovery decisions from storage and publication effects ([7509e9f](https://github.com/j2h4u/omi-collector/commit/7509e9fc24af6ebb174e0f4b0c7af3664cc81f4b))

## [1.0.1](https://github.com/j2h4u/omi-collector/compare/v1.0.0...v1.0.1) (2026-10-28)


### Fixes

* reduce background work and enforce template QA ([#309](https://github.com/j2h4u/omi-collector/issues/309)) ([3fea8cb](https://github.com/j2h4u/omi-collector/commit/3fea8cb61848aafb612315bcaf5c599bbcfb9c3b))

## [1.0.0](https://github.com/j2h4u/omi-collector/compare/v0.19.11...v1.0.0) (2026-10-28)


### ⚠ BREAKING CHANGES

* expose persistent pendant storage failure episodes ([#308](https://github.com/j2h4u/omi-collector/issues/308))

### Features

* expose persistent pendant storage failure episodes ([#308](https://github.com/j2h4u/omi-collector/issues/308)) ([b25e584](https://github.com/j2h4u/omi-collector/commit/b25e584894c720221446b785ab60e187d0fd4cad))


### Performance

* pause idle pendant discovery between scan windows ([0c2670f](https://github.com/j2h4u/omi-collector/commit/0c2670f77257a64df051b71e77bbf85b86195ab1))


### Tests

* control publication retry clock under slow I/O ([0c2670f](https://github.com/j2h4u/omi-collector/commit/0c2670f77257a64df051b71e77bbf85b86195ab1))

## [0.19.11](https://github.com/j2h4u/omi-collector/compare/v0.19.10...v0.19.11) (2026-10-28)


### Performance

* avoid duplicate radio diagnostics during healthy scans ([52c7073](https://github.com/j2h4u/omi-collector/commit/52c7073a42cff4ced3d5fe99f2db309daf9f18d8))


### Tests

* allow slow SQLite in battery finalization guard ([52c7073](https://github.com/j2h4u/omi-collector/commit/52c7073a42cff4ced3d5fe99f2db309daf9f18d8))

## [0.19.10](https://github.com/j2h4u/omi-collector/compare/v0.19.9...v0.19.10) (2026-10-28)


### Fixes

* persist redacted stacks for unexpected publication failures ([91943cf](https://github.com/j2h4u/omi-collector/commit/91943cf6fe559eb22901ae01e01f15371d6b06b6))


### CI

* revalidate release metadata when pull requests are edited ([91943cf](https://github.com/j2h4u/omi-collector/commit/91943cf6fe559eb22901ae01e01f15371d6b06b6))

## [0.19.9](https://github.com/j2h4u/omi-collector/compare/v0.19.8...v0.19.9) (2026-10-28)


### Fixes

* iterate publication followups without growing the stack ([f8d6f72](https://github.com/j2h4u/omi-collector/commit/f8d6f72cc4b5c79b8008a4a9d45807945715ecea))


### Tests

* restrict migration open-wrapper default permissions ([f8d6f72](https://github.com/j2h4u/omi-collector/commit/f8d6f72cc4b5c79b8008a4a9d45807945715ecea))
* synchronize observation close cancellation explicitly ([f8d6f72](https://github.com/j2h4u/omi-collector/commit/f8d6f72cc4b5c79b8008a4a9d45807945715ecea))

## [0.19.8](https://github.com/j2h4u/omi-collector/compare/v0.19.7...v0.19.8) (2026-10-27)


### Maintenance

* **deps-dev:** bump ruff from 0.17.1 to 0.17.2 in the python-minor-patch group ([#295](https://github.com/j2h4u/omi-collector/issues/295)) ([a4c4aba](https://github.com/j2h4u/omi-collector/commit/a4c4abac6658e8cd03c6001dd34812ba3174b699))
* **deps:** bump the github-actions group with 5 updates ([#296](https://github.com/j2h4u/omi-collector/issues/296)) ([37c68fe](https://github.com/j2h4u/omi-collector/commit/37c68fec7d982aa2377f18bed884bbc6c7c5102f))

## [0.19.7](https://github.com/j2h4u/omi-collector/compare/v0.19.6...v0.19.7) (2026-10-27)


### Fixes

* stop idle cleanup from rehashing ready audio ([#297](https://github.com/j2h4u/omi-collector/issues/297)) ([c3758c6](https://github.com/j2h4u/omi-collector/commit/c3758c69dd1537449791ad9bb02659cc9fca05b9))

## [0.19.6](https://github.com/j2h4u/omi-collector/compare/v0.19.5...v0.19.6) (2026-10-23)


### Fixes

* **capture:** enforce the Ogg-only public audio handoff ([1b5d038](https://github.com/j2h4u/omi-collector/commit/1b5d0382361973813027754ec30fdf3d9d9a9137))
* **migration:** preserve internal audio and actionable refusal states ([1b5d038](https://github.com/j2h4u/omi-collector/commit/1b5d0382361973813027754ec30fdf3d9d9a9137))
* **recovery:** validate v2 publication cohorts before startup ([1b5d038](https://github.com/j2h4u/omi-collector/commit/1b5d0382361973813027754ec30fdf3d9d9a9137))


### Tests

* **capture:** cover transactional v2 recovery and custody ([1b5d038](https://github.com/j2h4u/omi-collector/commit/1b5d0382361973813027754ec30fdf3d9d9a9137))

## [0.19.5](https://github.com/j2h4u/omi-collector/compare/v0.19.4...v0.19.5) (2026-10-23)


### Documentation

* correct downstream ownership in README ([#291](https://github.com/j2h4u/omi-collector/issues/291)) ([67a829b](https://github.com/j2h4u/omi-collector/commit/67a829b5337a9b5eeee715a338ed79792df3d883))

## [0.19.4](https://github.com/j2h4u/omi-collector/compare/v0.19.3...v0.19.4) (2026-10-23)


### Fixes

* **deploy:** build immutable reviewed sources and report cleanup failures ([a975d8b](https://github.com/j2h4u/omi-collector/commit/a975d8b8c4d8f6bc6fc28cae8a08fd7d862f023b))
* **status:** bind active progress to current service and tolerate bounded busy reads ([a975d8b](https://github.com/j2h4u/omi-collector/commit/a975d8b8c4d8f6bc6fc28cae8a08fd7d862f023b))


### Performance

* **capture:** avoid repeated scans while audio accumulates below threshold ([a975d8b](https://github.com/j2h4u/omi-collector/commit/a975d8b8c4d8f6bc6fc28cae8a08fd7d862f023b))
* **qa:** reuse full coverage and Docker builds while yielding to foreground work ([a975d8b](https://github.com/j2h4u/omi-collector/commit/a975d8b8c4d8f6bc6fc28cae8a08fd7d862f023b))

## [0.19.3](https://github.com/j2h4u/omi-collector/compare/v0.19.2...v0.19.3) (2026-10-22)


### Maintenance

* **deps-dev:** bump ruff from 0.17.0 to 0.17.1 in the python-minor-patch group across 1 directory ([#282](https://github.com/j2h4u/omi-collector/issues/282)) ([b1c2f82](https://github.com/j2h4u/omi-collector/commit/b1c2f8277b9ec5876ad580a9c49f299c79a8fadb))
* **deps:** bump the github-actions group with 3 updates ([#283](https://github.com/j2h4u/omi-collector/issues/283)) ([bc40851](https://github.com/j2h4u/omi-collector/commit/bc40851064d68aae0cd671a2828885a9d3fd5b2e))

## [0.19.2](https://github.com/j2h4u/omi-collector/compare/v0.19.1...v0.19.2) (2026-10-22)


### Fixes

* retain Bluetooth scanner teardown across timeout and intentional shutdown ([2ef24aa](https://github.com/j2h4u/omi-collector/commit/2ef24aa7e930253f37cb7376f5ee459518f5f764))


### Refactoring

* run Collector deployment and runtime under the personal owner ([2ef24aa](https://github.com/j2h4u/omi-collector/commit/2ef24aa7e930253f37cb7376f5ee459518f5f764))

## [0.19.1](https://github.com/j2h4u/omi-collector/compare/v0.19.0...v0.19.1) (2026-10-22)


### Fixes

* close recovery lifecycle and cutover gaps ([a4f56db](https://github.com/j2h4u/omi-collector/commit/a4f56db5f985174dd83938ba282ae303140fd2ed))
* reuse interrupted capture receipts when closing visits ([a4f56db](https://github.com/j2h4u/omi-collector/commit/a4f56db5f985174dd83938ba282ae303140fd2ed))

## [0.19.0](https://github.com/j2h4u/omi-collector/compare/v0.18.0...v0.19.0) (2026-10-18)


### Features

* add isolated local Ogg Opus packaging and public audio timelines ([d3af7ce](https://github.com/j2h4u/omi-collector/commit/d3af7ce66730cf479303eed1f65b0012d23acbc9))
* integrate recoverable publication with private SQLite custody and coordinated cutover ([d3af7ce](https://github.com/j2h4u/omi-collector/commit/d3af7ce66730cf479303eed1f65b0012d23acbc9))

## [0.18.0](https://github.com/j2h4u/omi-collector/compare/v0.17.2...v0.18.0) (2026-10-18)


### Features

* preserve replay custody in bounded SQLite proof pages ([#278](https://github.com/j2h4u/omi-collector/issues/278)) ([2e3c4b9](https://github.com/j2h4u/omi-collector/commit/2e3c4b9a561d28470bcf4985aa4bb508ef11b64d))

## [0.17.2](https://github.com/j2h4u/omi-collector/compare/v0.17.1...v0.17.2) (2026-10-18)


### Documentation

* define reviewed public audio contract and rollout ([#276](https://github.com/j2h4u/omi-collector/issues/276)) ([9634adb](https://github.com/j2h4u/omi-collector/commit/9634adb75bcc52a9da1a3a4c1b61afe22a451e66))

## [0.17.1](https://github.com/j2h4u/omi-collector/compare/v0.17.0...v0.17.1) (2026-10-18)


### Fixes

* inherit setgid under systemd restrictions ([70c4718](https://github.com/j2h4u/omi-collector/commit/70c4718da38f9371060602d9946def3c1dd6db43))
* preserve operator access on ready bundles ([70c4718](https://github.com/j2h4u/omi-collector/commit/70c4718da38f9371060602d9946def3c1dd6db43))

## [0.17.0](https://github.com/j2h4u/omi-collector/compare/v0.16.1...v0.17.0) (2026-10-18)


### Features

* detect and preserve silent BLE receive failures ([#272](https://github.com/j2h4u/omi-collector/issues/272)) ([0aba9fc](https://github.com/j2h4u/omi-collector/commit/0aba9fc69a8590c1397fa62e18a62bd538a3e893))

## [0.16.1](https://github.com/j2h4u/omi-collector/compare/v0.16.0...v0.16.1) (2026-10-17)


### Fixes

* complete recovered downloads with exact certified firmware gaps ([af5204e](https://github.com/j2h4u/omi-collector/commit/af5204e9d0c4f2105ab3cbb2a531470e4ef01bc6))
* reject alternate collector roots when installed authority remains ([af5204e](https://github.com/j2h4u/omi-collector/commit/af5204e9d0c4f2105ab3cbb2a531470e4ef01bc6))
* remove abandoned public snapshot staging files after restart ([af5204e](https://github.com/j2h4u/omi-collector/commit/af5204e9d0c4f2105ab3cbb2a531470e4ef01bc6))


### Performance

* avoid rewriting unchanged public snapshots while preserving durable retries ([af5204e](https://github.com/j2h4u/omi-collector/commit/af5204e9d0c4f2105ab3cbb2a531470e4ef01bc6))

## [0.16.0](https://github.com/j2h4u/omi-collector/compare/v0.15.0...v0.16.0) (2026-10-17)


### Features

* publish a durable pendant drain snapshot ([5e77d3a](https://github.com/j2h4u/omi-collector/commit/5e77d3a02a1cf1b4f27180d9729623774f97f239))


### Fixes

* allow the provisioned public directory on first install ([5e77d3a](https://github.com/j2h4u/omi-collector/commit/5e77d3a02a1cf1b4f27180d9729623774f97f239))

## [0.15.0](https://github.com/j2h4u/omi-collector/compare/v0.14.4...v0.15.0) (2026-10-17)


### Features

* retain bundle formation and recording dates in SQLite ([#266](https://github.com/j2h4u/omi-collector/issues/266)) ([16d39b8](https://github.com/j2h4u/omi-collector/commit/16d39b81ac51821f4b0d9c69ead7ae9d974d6ed8))

## [0.14.4](https://github.com/j2h4u/omi-collector/compare/v0.14.3...v0.14.4) (2026-10-16)


### Refactoring

* remove completed v1 audio cutover ([#264](https://github.com/j2h4u/omi-collector/issues/264)) ([eb5b478](https://github.com/j2h4u/omi-collector/commit/eb5b47803b91e99622b3ad23771b3dd9b7599a0c))

## [0.14.3](https://github.com/j2h4u/omi-collector/compare/v0.14.2...v0.14.3) (2026-10-16)


### Fixes

* retain redacted stack context for fatal device errors ([#262](https://github.com/j2h4u/omi-collector/issues/262)) ([3d90abd](https://github.com/j2h4u/omi-collector/commit/3d90abd6fa1efebaca8d6815b7fd5769c54d006a))

## [0.14.2](https://github.com/j2h4u/omi-collector/compare/v0.14.1...v0.14.2) (2026-10-16)


### Fixes

* allow device status during audio capture ([#260](https://github.com/j2h4u/omi-collector/issues/260)) ([18cd936](https://github.com/j2h4u/omi-collector/commit/18cd936bcd2862c8b107d42a0eabec942d163e84))

## [0.14.1](https://github.com/j2h4u/omi-collector/compare/v0.14.0...v0.14.1) (2026-10-16)


### Refactoring

* share collector shutdown paths and remove unused legacy readers ([0d9d1b1](https://github.com/j2h4u/omi-collector/commit/0d9d1b1457d900702f748f22a4a20c8aeac8b865))

## [0.14.0](https://github.com/j2h4u/omi-collector/compare/v0.13.2...v0.14.0) (2026-10-15)


### Features

* compact retired audio and simplify operator configuration ([7508f61](https://github.com/j2h4u/omi-collector/commit/7508f6124d94eda0558c5a206f7dbc4acfe99922))


### Fixes

* reject unrepresentable bundle audio thresholds ([7508f61](https://github.com/j2h4u/omi-collector/commit/7508f6124d94eda0558c5a206f7dbc4acfe99922))

## [0.13.2](https://github.com/j2h4u/omi-collector/compare/v0.13.1...v0.13.2) (2026-10-15)


### Documentation

* clarify compaction admission lifecycle ([cc3dcc5](https://github.com/j2h4u/omi-collector/commit/cc3dcc51126b44beee3239ad59952569e7936dbb))
* explain cumulative READY audio threshold ([cc3dcc5](https://github.com/j2h4u/omi-collector/commit/cc3dcc51126b44beee3239ad59952569e7936dbb))
* plan SQLite compaction lifecycle ([cc3dcc5](https://github.com/j2h4u/omi-collector/commit/cc3dcc51126b44beee3239ad59952569e7936dbb))

## [0.13.1](https://github.com/j2h4u/omi-collector/compare/v0.13.0...v0.13.1) (2026-10-15)


### Fixes

* **status:** keep inspection off READY audio and retire private roots ([cd29a26](https://github.com/j2h4u/omi-collector/commit/cd29a26d35f02048edbfefbe8e72dec6332b1651))


### Tests

* await deferred publication callback before asserting order ([cd29a26](https://github.com/j2h4u/omi-collector/commit/cd29a26d35f02048edbfefbe8e72dec6332b1651))

## [0.13.0](https://github.com/j2h4u/omi-collector/compare/v0.12.5...v0.13.0) (2026-10-15)


### Features

* move internal audio custody into Collector SQLite ([afe3078](https://github.com/j2h4u/omi-collector/commit/afe30789cd02ae6cb2ceea26eeca7ac17bc0db41))


### Fixes

* bound terminal retention and recover migration state safely ([afe3078](https://github.com/j2h4u/omi-collector/commit/afe30789cd02ae6cb2ceea26eeca7ac17bc0db41))
* import SQL-backed v1 attempts with raw-only directories ([e1b94b1](https://github.com/j2h4u/omi-collector/commit/e1b94b10573cb6294ce0c49d5505efb3aeb60ab5))
* preserve captured audio across crashes and SQLite storage faults ([afe3078](https://github.com/j2h4u/omi-collector/commit/afe30789cd02ae6cb2ceea26eeca7ac17bc0db41))
* preserve stopped service state during failed deploy ([e1b94b1](https://github.com/j2h4u/omi-collector/commit/e1b94b10573cb6294ce0c49d5505efb3aeb60ab5))
* surface migration preflight refusal details ([e1b94b1](https://github.com/j2h4u/omi-collector/commit/e1b94b10573cb6294ce0c49d5505efb3aeb60ab5))


### Maintenance

* **deps:** bump python from `cad9a2c` to `a2b82f3` in the docker-images group ([#241](https://github.com/j2h4u/omi-collector/issues/241)) ([fa1660f](https://github.com/j2h4u/omi-collector/commit/fa1660fa0987f3859546aa5866a20c04d28b4fa8))
* **deps:** bump the github-actions group with 4 updates ([#243](https://github.com/j2h4u/omi-collector/issues/243)) ([41774d7](https://github.com/j2h4u/omi-collector/commit/41774d701d2595f1bba237c26c01d721e5d52428))


### Documentation

* require local gates and record live OMIC-16 capture ([e1b94b1](https://github.com/j2h4u/omi-collector/commit/e1b94b10573cb6294ce0c49d5505efb3aeb60ab5))


### Tests

* synchronize quality fault and writer process scenarios ([e1b94b1](https://github.com/j2h4u/omi-collector/commit/e1b94b10573cb6294ce0c49d5505efb3aeb60ab5))

## [0.12.5](https://github.com/j2h4u/omi-collector/compare/v0.12.4...v0.12.5) (2026-10-13)


### Maintenance

* **deps-dev:** bump ruff from 0.16.10 to 0.17.0 in the python-minor-patch group across 1 directory ([#242](https://github.com/j2h4u/omi-collector/issues/242)) ([17d708b](https://github.com/j2h4u/omi-collector/commit/17d708b5b1e2fcf22296e249e2fea766ab48124c))

## [0.12.4](https://github.com/j2h4u/omi-collector/compare/v0.12.3...v0.12.4) (2026-10-13)


### Documentation

* accept internal SQLite implementation plan ([#246](https://github.com/j2h4u/omi-collector/issues/246)) ([571c319](https://github.com/j2h4u/omi-collector/commit/571c3198d630fa6ef49eaceadc7cae93e8be9ec7))

## [0.12.3](https://github.com/j2h4u/omi-collector/compare/v0.12.2...v0.12.3) (2026-10-13)


### Fixes

* **state:** allow retired rescue after authenticated cleanup ([#244](https://github.com/j2h4u/omi-collector/issues/244)) ([c4b7863](https://github.com/j2h4u/omi-collector/commit/c4b786349ff17b7ac7f7a6dc60433225da34f787))

## [0.12.2](https://github.com/j2h4u/omi-collector/compare/v0.12.1...v0.12.2) (2026-10-12)


### Fixes

* **capture:** reclaim authenticated retired attempt raw ([0154746](https://github.com/j2h4u/omi-collector/commit/0154746e6f41c64862e2cecd7198b76cbe14b5a5))
* **ops:** grant operator read access across deployments ([0154746](https://github.com/j2h4u/omi-collector/commit/0154746e6f41c64862e2cecd7198b76cbe14b5a5))


### Documentation

* audit Collector file necessity and retention ([0154746](https://github.com/j2h4u/omi-collector/commit/0154746e6f41c64862e2cecd7198b76cbe14b5a5))

## [0.12.1](https://github.com/j2h4u/omi-collector/compare/v0.12.0...v0.12.1) (2026-10-12)


### Fixes

* **state:** accept unavailable RSSI during legacy cutover ([#237](https://github.com/j2h4u/omi-collector/issues/237)) ([9800f47](https://github.com/j2h4u/omi-collector/commit/9800f475919dfee2d36201566b3ad350182f4470))

## [0.12.0](https://github.com/j2h4u/omi-collector/compare/v0.11.23...v0.12.0) (2026-10-12)


### Features

* **state:** consolidate Collector mutable state in SQLite ([b35fa57](https://github.com/j2h4u/omi-collector/commit/b35fa57c3becef609c5d22c351d56c1085c65a25))


### Fixes

* **security:** project safe collector diagnostics before logging ([b35fa57](https://github.com/j2h4u/omi-collector/commit/b35fa57c3becef609c5d22c351d56c1085c65a25))
* **state:** retain sparse recovery clock custody at cutover ([b35fa57](https://github.com/j2h4u/omi-collector/commit/b35fa57c3becef609c5d22c351d56c1085c65a25))

## [0.11.23](https://github.com/j2h4u/omi-collector/compare/v0.11.22...v0.11.23) (2026-10-11)


### Fixes

* **capture:** repeat idle sweeps and serialize clock appends ([#233](https://github.com/j2h4u/omi-collector/issues/233)) ([d55dfa8](https://github.com/j2h4u/omi-collector/commit/d55dfa827eeb5c3e50c4bd293282cd66a994acb0))

## [0.11.22](https://github.com/j2h4u/omi-collector/compare/v0.11.21...v0.11.22) (2026-10-10)


### Documentation

* archive Omi migration and release status ([#231](https://github.com/j2h4u/omi-collector/issues/231)) ([98739e1](https://github.com/j2h4u/omi-collector/commit/98739e134289e49c8c54028aea5119e48784eb4c))

## [0.11.21](https://github.com/j2h4u/omi-collector/compare/v0.11.20...v0.11.21) (2026-10-10)


### Fixes

* **release:** attest squash settings before merge ([#230](https://github.com/j2h4u/omi-collector/issues/230)) ([827e2cb](https://github.com/j2h4u/omi-collector/commit/827e2cb5d2811ba79eb0b80e299ea4e1b4a4a7d3))
* **release:** validate title-only squash metadata ([#228](https://github.com/j2h4u/omi-collector/issues/228)) ([f0b4de7](https://github.com/j2h4u/omi-collector/commit/f0b4de7f9e075e146ef0bb4aa55a6521c7fa8cf6))


### Maintenance

* **deps-dev:** bump actionlint-py from 1.7.12.24 to 1.7.12.25 ([#142](https://github.com/j2h4u/omi-collector/issues/142)) ([3aecb51](https://github.com/j2h4u/omi-collector/commit/3aecb51863535e151d436be66797b2f6fedb4518))
* **deps:** bump the github-actions group across 1 directory with 4 updates ([#143](https://github.com/j2h4u/omi-collector/issues/143)) ([82f1df1](https://github.com/j2h4u/omi-collector/commit/82f1df12e0a2b0c52e228de9ce6f4e35e23c4221))
* **deps:** bump the python-minor-patch group across 1 directory with 4 updates ([#221](https://github.com/j2h4u/omi-collector/issues/221)) ([7b1e8a1](https://github.com/j2h4u/omi-collector/commit/7b1e8a1b19ce60f45485fba10e540df855282aca))

## [0.11.20](https://github.com/j2h4u/omi-collector/compare/v0.11.19...v0.11.20) (2026-10-10)


### Fixes

* **ble:** avoid false shutdown diagnostic after queue drain ([c17c564](https://github.com/j2h4u/omi-collector/commit/c17c5640a96c1c2973a3b445e4fe2b26cadef41b))
* keep confirmed loss as quality statistics ([#224](https://github.com/j2h4u/omi-collector/issues/224)) ([be213d8](https://github.com/j2h4u/omi-collector/commit/be213d878af1cccd0bbb13c7fb00bfa432d7c62d))


### Tests

* cover mutation safety boundaries ([#225](https://github.com/j2h4u/omi-collector/issues/225)) ([1715170](https://github.com/j2h4u/omi-collector/commit/171517097c19ad768634d2cf074b07cd4efda0d9))

## [0.11.19](https://github.com/j2h4u/omi-collector/compare/v0.11.18...v0.11.19) (2026-10-10)


### Documentation

* record checkpoint access rollout evidence ([a31a6b2](https://github.com/j2h4u/omi-collector/commit/a31a6b23519ea20b4c46a893bf91f3355a7a0236))
* separate checkpoint access from publication recovery ([a31a6b2](https://github.com/j2h4u/omi-collector/commit/a31a6b23519ea20b4c46a893bf91f3355a7a0236))

## [0.11.18](https://github.com/j2h4u/omi-collector/compare/v0.11.17...v0.11.18) (2026-10-09)


### Documentation

* track the checkpoint access contract and rollout ([#219](https://github.com/j2h4u/omi-collector/issues/219)) ([23dafc0](https://github.com/j2h4u/omi-collector/commit/23dafc0a96d359353bcfd30c0460567057ff3edc))

## [0.11.17](https://github.com/j2h4u/omi-collector/compare/v0.11.16...v0.11.17) (2026-10-09)


### Fixes

* validate publication checkpoint access ([#217](https://github.com/j2h4u/omi-collector/issues/217)) ([2c56066](https://github.com/j2h4u/omi-collector/commit/2c5606652c29b728c8e40307267941ce0397b828))

## [0.11.16](https://github.com/j2h4u/omi-collector/compare/v0.11.15...v0.11.16) (2026-10-09)


### Fixes

* enforce capture and audit lifecycle invariants ([86c24be](https://github.com/j2h4u/omi-collector/commit/86c24be746903d4dc0a9766583877bdfe92e5452))

## [0.11.15](https://github.com/j2h4u/omi-collector/compare/v0.11.14...v0.11.15) (2026-10-08)


### Fixes

* **metrics:** account for sparse ready ranges ([#213](https://github.com/j2h4u/omi-collector/issues/213)) ([dc5625b](https://github.com/j2h4u/omi-collector/commit/dc5625b1c9cd77e58718032d199b553a9b760e62))

## [0.11.14](https://github.com/j2h4u/omi-collector/compare/v0.11.13...v0.11.14) (2026-10-07)


### Tests

* improve collector mutation regression coverage ([2be4777](https://github.com/j2h4u/omi-collector/commit/2be477728ac2d2ab34e33ca92682ee9854c35ab6))

## [0.11.13](https://github.com/j2h4u/omi-collector/compare/v0.11.12...v0.11.13) (2026-10-07)


### Fixes

* **capture:** split discontinuous ready audio ([#209](https://github.com/j2h4u/omi-collector/issues/209)) ([14b78db](https://github.com/j2h4u/omi-collector/commit/14b78db4de380fa2795587e29fc7555b130f45da))

## [0.11.12](https://github.com/j2h4u/omi-collector/compare/v0.11.11...v0.11.12) (2026-10-07)


### Tests

* cover quarantine path guard edges ([#207](https://github.com/j2h4u/omi-collector/issues/207)) ([ab97949](https://github.com/j2h4u/omi-collector/commit/ab97949429de3fefb60a68b40bd9853624b4c352))

## [0.11.11](https://github.com/j2h4u/omi-collector/compare/v0.11.10...v0.11.11) (2026-10-07)


### Fixes

* **deploy:** isolate uv config and release checkout permissions ([#205](https://github.com/j2h4u/omi-collector/issues/205)) ([a48a949](https://github.com/j2h4u/omi-collector/commit/a48a949beb10152ede7c7de12a81f4b26dbf50e7))

## [0.11.10](https://github.com/j2h4u/omi-collector/compare/v0.11.9...v0.11.10) (2026-10-07)


### Fixes

* **capture:** own ready publication lifecycle ([f7290fc](https://github.com/j2h4u/omi-collector/commit/f7290fcd87f5bd1fca8d10a5dc29703e7920a162))
* **config:** remove inactive ready max wait option ([f7290fc](https://github.com/j2h4u/omi-collector/commit/f7290fcd87f5bd1fca8d10a5dc29703e7920a162))
* **mutation:** tolerate verified zombie exit races ([f7290fc](https://github.com/j2h4u/omi-collector/commit/f7290fcd87f5bd1fca8d10a5dc29703e7920a162))


### Tests

* **publication:** retain retry task before wakeup ([f7290fc](https://github.com/j2h4u/omi-collector/commit/f7290fcd87f5bd1fca8d10a5dc29703e7920a162))

## [0.11.9](https://github.com/j2h4u/omi-collector/compare/v0.11.8...v0.11.9) (2026-10-07)


### Style

* **test:** format BLE observability and presence machine tests ([2c38318](https://github.com/j2h4u/omi-collector/commit/2c383188bf4e341a6c7a3dace413073aee610261))
* **test:** format BLE observability and presence machine tests ([c2ab833](https://github.com/j2h4u/omi-collector/commit/c2ab83310683d31cb9895df1bb88def1ceaa030e))


### Tests

* assert presence machine values are immutable ([2c38318](https://github.com/j2h4u/omi-collector/commit/2c383188bf4e341a6c7a3dace413073aee610261))
* assert presence machine values are immutable ([c2ab833](https://github.com/j2h4u/omi-collector/commit/c2ab83310683d31cb9895df1bb88def1ceaa030e))
* cover BLE observation dispatch race and immutable records ([2c38318](https://github.com/j2h4u/omi-collector/commit/2c383188bf4e341a6c7a3dace413073aee610261))
* cover BLE observation dispatch race and immutable records ([c2ab833](https://github.com/j2h4u/omi-collector/commit/c2ab83310683d31cb9895df1bb88def1ceaa030e))

## [0.11.8](https://github.com/j2h4u/omi-collector/compare/v0.11.7...v0.11.8) (2026-10-07)


### Tests

* strengthen presence error mutation coverage ([18d97c0](https://github.com/j2h4u/omi-collector/commit/18d97c0be385cf5470775a3baca2bb715142168d))

## [0.11.7](https://github.com/j2h4u/omi-collector/compare/v0.11.6...v0.11.7) (2026-10-07)


### Fixes

* **test:** narrow owner receipt payload types ([7693ed7](https://github.com/j2h4u/omi-collector/commit/7693ed7361e436e398f7360982ca66316fc061c9))
* **test:** narrow owner receipt payload types ([4b41bff](https://github.com/j2h4u/omi-collector/commit/4b41bff1f8e1d6176cc79d25fbd60646e4125bd2))
* **test:** narrow owner receipt payload types ([87607dd](https://github.com/j2h4u/omi-collector/commit/87607dd466391bdce37d48de33ac35dbbeedb66a))
* **test:** narrow owner receipt payload types ([8d46ccb](https://github.com/j2h4u/omi-collector/commit/8d46ccb57aaa2fd63e2ca4712eaf96f71da81793))
* **test:** narrow owner receipt payload types ([6e48b68](https://github.com/j2h4u/omi-collector/commit/6e48b68fe8b0c1f34621b57dcd0c95f2140a0b20))
* **test:** narrow owner receipt payload types ([6b0aa6e](https://github.com/j2h4u/omi-collector/commit/6b0aa6ebf30648fc629b8e065a70facfd3ec9dcb))


### Style

* format machine immutability test signatures ([54aabc8](https://github.com/j2h4u/omi-collector/commit/54aabc83dcae47ad4babcc0264490b1e69b95fa9))
* format machine immutability test signatures ([b8a77c8](https://github.com/j2h4u/omi-collector/commit/b8a77c8c6f0777a8051669f94ba43cabc20b3aa1))
* format machine immutability test signatures ([6387f0d](https://github.com/j2h4u/omi-collector/commit/6387f0d0ca9c76ff1a9085cdc09d88da9d05a281))
* **test:** format mutation campaign helpers ([7693ed7](https://github.com/j2h4u/omi-collector/commit/7693ed7361e436e398f7360982ca66316fc061c9))
* **test:** format mutation campaign helpers ([4b41bff](https://github.com/j2h4u/omi-collector/commit/4b41bff1f8e1d6176cc79d25fbd60646e4125bd2))
* **test:** format mutation campaign helpers ([87607dd](https://github.com/j2h4u/omi-collector/commit/87607dd466391bdce37d48de33ac35dbbeedb66a))
* **test:** format mutation campaign helpers ([8d46ccb](https://github.com/j2h4u/omi-collector/commit/8d46ccb57aaa2fd63e2ca4712eaf96f71da81793))
* **test:** format mutation campaign helpers ([6e48b68](https://github.com/j2h4u/omi-collector/commit/6e48b68fe8b0c1f34621b57dcd0c95f2140a0b20))
* **test:** format mutation campaign helpers ([6b0aa6e](https://github.com/j2h4u/omi-collector/commit/6b0aa6ebf30648fc629b8e065a70facfd3ec9dcb))


### Tests

* assert machine dataclasses are frozen ([54aabc8](https://github.com/j2h4u/omi-collector/commit/54aabc83dcae47ad4babcc0264490b1e69b95fa9))
* assert machine dataclasses are frozen ([b8a77c8](https://github.com/j2h4u/omi-collector/commit/b8a77c8c6f0777a8051669f94ba43cabc20b3aa1))
* assert machine dataclasses are frozen ([6387f0d](https://github.com/j2h4u/omi-collector/commit/6387f0d0ca9c76ff1a9085cdc09d88da9d05a281))
* bound mutation scope control requests ([#194](https://github.com/j2h4u/omi-collector/issues/194)) ([90d4bf4](https://github.com/j2h4u/omi-collector/commit/90d4bf443a027b308aebacc6fd06302e64f51b50))
* **mutation:** bound owner receipt scenarios ([7693ed7](https://github.com/j2h4u/omi-collector/commit/7693ed7361e436e398f7360982ca66316fc061c9))
* **mutation:** bound owner receipt scenarios ([4b41bff](https://github.com/j2h4u/omi-collector/commit/4b41bff1f8e1d6176cc79d25fbd60646e4125bd2))
* **mutation:** bound owner receipt scenarios ([87607dd](https://github.com/j2h4u/omi-collector/commit/87607dd466391bdce37d48de33ac35dbbeedb66a))
* **mutation:** bound owner receipt scenarios ([8d46ccb](https://github.com/j2h4u/omi-collector/commit/8d46ccb57aaa2fd63e2ca4712eaf96f71da81793))
* **mutation:** bound owner receipt scenarios ([6e48b68](https://github.com/j2h4u/omi-collector/commit/6e48b68fe8b0c1f34621b57dcd0c95f2140a0b20))
* **mutation:** bound owner receipt scenarios ([6b0aa6e](https://github.com/j2h4u/omi-collector/commit/6b0aa6ebf30648fc629b8e065a70facfd3ec9dcb))
* **qa:** bound lifecycle cleanup and assert presence admission contracts ([62adaea](https://github.com/j2h4u/omi-collector/commit/62adaea11168722535c3971228afd66b17a76209))
* **qa:** reduce startup maintenance test locals ([62adaea](https://github.com/j2h4u/omi-collector/commit/62adaea11168722535c3971228afd66b17a76209))

## [0.11.6](https://github.com/j2h4u/omi-collector/compare/v0.11.5...v0.11.6) (2026-10-06)


### Tests

* **qa:** fail stalled mutation paths without waiting for timeouts ([#191](https://github.com/j2h4u/omi-collector/issues/191)) ([3190f49](https://github.com/j2h4u/omi-collector/commit/3190f491f085f6194d24d63704b224d85b62f946))

## [0.11.5](https://github.com/j2h4u/omi-collector/compare/v0.11.4...v0.11.5) (2026-10-05)


### Fixes

* **qa:** budget mutation timeouts by selected test scope ([#189](https://github.com/j2h4u/omi-collector/issues/189)) ([6b9f041](https://github.com/j2h4u/omi-collector/commit/6b9f041763ff0d052dbf2b5efd76c52b45dd37a3))
* **tests:** stabilize mutation audit baseline fixtures ([aef3c99](https://github.com/j2h4u/omi-collector/commit/aef3c99b725978111e219f3cfbcc39d42532daac))

## [0.11.4](https://github.com/j2h4u/omi-collector/compare/v0.11.3...v0.11.4) (2026-10-05)


### Fixes

* **mutation:** select resumable audit job safely ([65b1d6d](https://github.com/j2h4u/omi-collector/commit/65b1d6d67d231dab1e1f13ce8c02beecca3e7da7))

## [0.11.3](https://github.com/j2h4u/omi-collector/compare/v0.11.2...v0.11.3) (2026-10-05)


### Fixes

* **mutation:** bound full-suite and cleanup budgets ([67bc580](https://github.com/j2h4u/omi-collector/commit/67bc5804daee1e393e4d7a181fe84d95db1de795))
* **mutation:** budget full-suite workers from measured baseline ([67bc580](https://github.com/j2h4u/omi-collector/commit/67bc5804daee1e393e4d7a181fe84d95db1de795))


### Tests

* **writer:** bound native failure cleanup ([67bc580](https://github.com/j2h4u/omi-collector/commit/67bc5804daee1e393e4d7a181fe84d95db1de795))

## [0.11.2](https://github.com/j2h4u/omi-collector/compare/v0.11.1...v0.11.2) (2026-10-05)


### Fixes

* **mutation:** isolate nested owner token and report terminal state ([955f20a](https://github.com/j2h4u/omi-collector/commit/955f20a376a8a8a7edeb45d976e784ecc3d96a5e))

## [0.11.1](https://github.com/j2h4u/omi-collector/compare/v0.11.0...v0.11.1) (2026-10-05)


### Fixes

* **mutation:** ignore Gremlins coverage scratch file ([e7b3ef8](https://github.com/j2h4u/omi-collector/commit/e7b3ef8659203e9acb9b34df031d00a2dddc9562))
* **mutation:** repair public audit launch entrypoints ([e7b3ef8](https://github.com/j2h4u/omi-collector/commit/e7b3ef8659203e9acb9b34df031d00a2dddc9562))

## [0.11.0](https://github.com/j2h4u/omi-collector/compare/v0.10.2...v0.11.0) (2026-10-05)


### Features

* **mutation:** harden durable audit lifecycle ([#179](https://github.com/j2h4u/omi-collector/issues/179)) ([681d99e](https://github.com/j2h4u/omi-collector/commit/681d99e37ac6c5911a50685558f86e2ca1b99408))


### Fixes

* **qa:** audit the full project with resumable mutation results and verified outcomes ([f6a5253](https://github.com/j2h4u/omi-collector/commit/f6a525308b3cdb7492384d5bb89c38036934b03e))


### Build

* pin pytest-gremlins mutation runner ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))


### Documentation

* **qa:** document strict selector and provenance controls ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **qa:** record finite mutation queue disposition totals ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* record CI timeout and readiness repair ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* record mutation remediation evidence ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))


### Tests

* always close BLE transport observers ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* **ble:** cover transport readiness and reader delivery ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* bound disconnect notification wakeup ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* bound opportunistic presence readiness callers ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* bound presence scanner readiness waits ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* bound stalled finalization readiness ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* **capture:** verify clock and retry boundaries ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* clarify presence readiness watchdog binding ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* close all tracked quality journals ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* close quality journals in fake sync runs ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* cover partial retired batch receipts ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* own progress pump tasks with task groups ([658c1e7](https://github.com/j2h4u/omi-collector/commit/658c1e7af0f64a1e19b79a42b7205cae32d87bd5))
* **quality:** strengthen metric and observation contracts ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **quarantine:** preserve primary failures through cleanup ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **queue:** reconcile finite mutation outcomes by stable identity ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **storage:** cover durable staging and recovery invariants ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **telemetry:** verify child cleanup and FIFO failure handling ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))
* **writer:** verify progress ownership and cancellation behavior ([194baf3](https://github.com/j2h4u/omi-collector/commit/194baf3d62d057ba1161a26f228ce96983978789))

## [0.10.2](https://github.com/j2h4u/omi-collector/compare/v0.10.1...v0.10.2) (2026-10-01)


### Fixes

* **qa:** audit lifecycle behavior with reliable mutation tests ([#171](https://github.com/j2h4u/omi-collector/issues/171)) ([c8e3372](https://github.com/j2h4u/omi-collector/commit/c8e337222c4f84906672c9514cbddb95a3e6bfc3))

## [0.10.1](https://github.com/j2h4u/omi-collector/compare/v0.10.0...v0.10.1) (2026-10-01)


### Refactoring

* **capture:** share clock ledger locking and remove CLI forwarding ([#169](https://github.com/j2h4u/omi-collector/issues/169)) ([389532c](https://github.com/j2h4u/omi-collector/commit/389532c4c28cc0e33e06ea07aedd4db3c9415489))

## [0.10.0](https://github.com/j2h4u/omi-collector/compare/v0.9.9...v0.10.0) (2026-10-01)


### Features

* **capture:** accumulate audio across drained visits before packaging ([#167](https://github.com/j2h4u/omi-collector/issues/167)) ([7319a95](https://github.com/j2h4u/omi-collector/commit/7319a956650fbb16086c03bab12d2ef9e81cd4b6))

## [0.9.9](https://github.com/j2h4u/omi-collector/compare/v0.9.8...v0.9.9) (2026-09-30)


### Tests

* **capture:** bound durable resume checks without masking retries ([#165](https://github.com/j2h4u/omi-collector/issues/165)) ([ce23e41](https://github.com/j2h4u/omi-collector/commit/ce23e418fdad2c8d68cb3906b361baa14fa7e0a3))

## [0.9.8](https://github.com/j2h4u/omi-collector/compare/v0.9.7...v0.9.8) (2026-09-30)


### Fixes

* **capture:** coordinate clock publication and foreground leases ([#163](https://github.com/j2h4u/omi-collector/issues/163)) ([dbc3f5d](https://github.com/j2h4u/omi-collector/commit/dbc3f5d77a0d78c92cd20dca928fd18f8c9fb8f4))

## [0.9.7](https://github.com/j2h4u/omi-collector/compare/v0.9.6...v0.9.7) (2026-09-30)


### Fixes

* **capture:** enforce complete lifecycle transition contracts ([#161](https://github.com/j2h4u/omi-collector/issues/161)) ([28647a5](https://github.com/j2h4u/omi-collector/commit/28647a5d26971494ac9c2be111c572c202a0a958))

## [0.9.6](https://github.com/j2h4u/omi-collector/compare/v0.9.5...v0.9.6) (2026-09-30)


### Fixes

* **status:** clear publication warning after successful no-op recovery ([#159](https://github.com/j2h4u/omi-collector/issues/159)) ([3582a12](https://github.com/j2h4u/omi-collector/commit/3582a12df86e555ad6d943dd31944ad9d8e36474))

## [0.9.5](https://github.com/j2h4u/omi-collector/compare/v0.9.4...v0.9.5) (2026-09-30)


### Fixes

* **clock:** extend presence preflight budget ([#156](https://github.com/j2h4u/omi-collector/issues/156)) ([94493b2](https://github.com/j2h4u/omi-collector/commit/94493b21d6e1b3103e4191626cf0bf6de1c950d2))

## [0.9.4](https://github.com/j2h4u/omi-collector/compare/v0.9.3...v0.9.4) (2026-09-30)


### Fixes

* **status:** preserve final info and bound battery refresh ([#154](https://github.com/j2h4u/omi-collector/issues/154)) ([628bcda](https://github.com/j2h4u/omi-collector/commit/628bcdae989ba8aa95db0bb198cfb89f3ff8432d))

## [0.9.3](https://github.com/j2h4u/omi-collector/compare/v0.9.2...v0.9.3) (2026-09-30)


### Fixes

* **status:** refresh battery after successful drain ([#152](https://github.com/j2h4u/omi-collector/issues/152)) ([5a58e0f](https://github.com/j2h4u/omi-collector/commit/5a58e0ff04c55ae54380f06cf91401690675ce9c))

## [0.9.2](https://github.com/j2h4u/omi-collector/compare/v0.9.1...v0.9.2) (2026-09-30)


### Fixes

* **clock:** recover automatic corrections and preserve audio order ([#150](https://github.com/j2h4u/omi-collector/issues/150)) ([69f70b3](https://github.com/j2h4u/omi-collector/commit/69f70b392f3fa2ae26c127965e88bd71c55a8697))

## [0.9.1](https://github.com/j2h4u/omi-collector/compare/v0.9.0...v0.9.1) (2026-09-30)


### Documentation

* **ops:** check host BLE discovery before diagnosing pendant ([#147](https://github.com/j2h4u/omi-collector/issues/147)) ([79668c9](https://github.com/j2h4u/omi-collector/commit/79668c9bc00c94d886b2c22272ba0e886a76a8f0))

## [0.9.0](https://github.com/j2h4u/omi-collector/compare/v0.8.2...v0.9.0) (2026-09-30)


### Features

* **capture:** publish audio at complete pendant visit boundaries ([0c16742](https://github.com/j2h4u/omi-collector/commit/0c1674232674dd00e61b59cc9ef530afd103f364))


### Fixes

* **capture:** recover interrupted prefixes before waiting for advertisements ([0c16742](https://github.com/j2h4u/omi-collector/commit/0c1674232674dd00e61b59cc9ef530afd103f364))
* **capture:** retain publication ownership through repeated cancellation ([0c16742](https://github.com/j2h4u/omi-collector/commit/0c1674232674dd00e61b59cc9ef530afd103f364))

## [0.8.2](https://github.com/j2h4u/omi-collector/compare/v0.8.1...v0.8.2) (2026-09-25)


### Maintenance

* **deps:** sync Ruff and GitHub Actions updates ([#139](https://github.com/j2h4u/omi-collector/issues/139)) ([db11e7c](https://github.com/j2h4u/omi-collector/commit/db11e7c7065db0d8f4276009bd31272d51ff80b3))

## [0.8.1](https://github.com/j2h4u/omi-collector/compare/v0.8.0...v0.8.1) (2026-09-25)


### Fixes

* restore Bluetooth startup and device status ([#137](https://github.com/j2h4u/omi-collector/issues/137)) ([d3510d3](https://github.com/j2h4u/omi-collector/commit/d3510d34959e8e09ffd9bebb8023cb345d0b76d1))

## [0.8.0](https://github.com/j2h4u/omi-collector/compare/v0.7.6...v0.8.0) (2026-09-24)


### Features

* batch contiguous Omi drafts into hour-scale ready bundles ([b1bdb8e](https://github.com/j2h4u/omi-collector/commit/b1bdb8e5a5219f721a87b926d2090bea0616af52))
* batch contiguous Omi drafts into hour-scale ready bundles ([3276dd0](https://github.com/j2h4u/omi-collector/commit/3276dd05484f1e19bae3232509cc3e2bf9ec94d6))

## [0.7.6](https://github.com/j2h4u/omi-collector/compare/v0.7.5...v0.7.6) (2026-09-24)


### Refactoring

* **collector:** remove unused capture results ([#133](https://github.com/j2h4u/omi-collector/issues/133)) ([715cddd](https://github.com/j2h4u/omi-collector/commit/715cddd3f04aff9664f82858556e1e84c0f6d9c6))

## [0.7.5](https://github.com/j2h4u/omi-collector/compare/v0.7.4...v0.7.5) (2026-09-23)


### Refactoring

* **collector:** remove unused compatibility capture APIs ([#131](https://github.com/j2h4u/omi-collector/issues/131)) ([301f0b5](https://github.com/j2h4u/omi-collector/commit/301f0b5c9a07959a6f8e2d7b3ed5a63089c24b56))

## [0.7.4](https://github.com/j2h4u/omi-collector/compare/v0.7.3...v0.7.4) (2026-09-23)


### Refactoring

* **collector:** remove obsolete capture paths ([#129](https://github.com/j2h4u/omi-collector/issues/129)) ([0da2550](https://github.com/j2h4u/omi-collector/commit/0da25509dae62d0e6c6b26a612de03eeed132c2e))

## [0.7.3](https://github.com/j2h4u/omi-collector/compare/v0.7.2...v0.7.3) (2026-09-23)


### Fixes

* **collector:** attribute staging lock contention in service status ([#127](https://github.com/j2h4u/omi-collector/issues/127)) ([21e46c6](https://github.com/j2h4u/omi-collector/commit/21e46c6984bececec4610bc1ba20c5d38b956e96))

## [0.7.2](https://github.com/j2h4u/omi-collector/compare/v0.7.1...v0.7.2) (2026-09-23)


### Maintenance

* remove completed two-zone migration artifacts ([#125](https://github.com/j2h4u/omi-collector/issues/125)) ([de245ce](https://github.com/j2h4u/omi-collector/commit/de245cede580e409fc2154a976fbacdddbace467))

## [0.7.1](https://github.com/j2h4u/omi-collector/compare/v0.7.0...v0.7.1) (2026-09-23)


### Fixes

* **collector:** make two-zone migration root-runnable ([#123](https://github.com/j2h4u/omi-collector/issues/123)) ([94bc6ae](https://github.com/j2h4u/omi-collector/commit/94bc6ae78d2d4bd760cf657a9d5de8459490bd92))

## [0.7.0](https://github.com/j2h4u/omi-collector/compare/v0.6.18...v0.7.0) (2026-09-23)


### Features

* **clock:** persist confirmed RTC segment evidence ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))
* **collector:** add one-time two-zone migration tool ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))
* **collector:** finalize raw drafts into ready bundles ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))
* **collector:** retire acknowledged ready bundles ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))


### Fixes

* **clock:** bound RTC timestamp uncertainty ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))
* **collector:** accept terminal ready acknowledgements ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))


### Documentation

* plan two-zone Omi pipeline migration ([0fe50ef](https://github.com/j2h4u/omi-collector/commit/0fe50ef9d62c20364a39360ea82059fb4f86cd94))

## [0.6.18](https://github.com/j2h4u/omi-collector/compare/v0.6.17...v0.6.18) (2026-09-23)


### Fixes

* **clock:** keep healthy observations ephemeral ([5b64a9d](https://github.com/j2h4u/omi-collector/commit/5b64a9d9d0fd52c97d2bae8b472c98d699d5f134))
* restore pendant clock correction ([88a5ac9](https://github.com/j2h4u/omi-collector/commit/88a5ac90b18888e0901a922790976a061e810b70))

## [0.6.17](https://github.com/j2h4u/omi-collector/compare/v0.6.16...v0.6.17) (2026-09-23)


### Tests

* bound pytest runs and close writer threads on failure ([#117](https://github.com/j2h4u/omi-collector/issues/117)) ([6929926](https://github.com/j2h4u/omi-collector/commit/69299266b0f701e7266bd90dc0be05cc4fbbc53a))

## [0.6.16](https://github.com/j2h4u/omi-collector/compare/v0.6.15...v0.6.16) (2026-09-22)


### Fixes

* preserve concurrent writer finalization ([#115](https://github.com/j2h4u/omi-collector/issues/115)) ([6d4e505](https://github.com/j2h4u/omi-collector/commit/6d4e5056c8e45116a2cb84675028d65c2a63b5f3))


### Refactoring

* type required capture ports ([#114](https://github.com/j2h4u/omi-collector/issues/114)) ([9bee6cf](https://github.com/j2h4u/omi-collector/commit/9bee6cf9133012c6e51b3dbfec5938caf61935d9))

## [0.6.15](https://github.com/j2h4u/omi-collector/compare/v0.6.14...v0.6.15) (2026-09-22)


### Fixes

* retain historical timeline repairs ([#112](https://github.com/j2h4u/omi-collector/issues/112)) ([3c90b31](https://github.com/j2h4u/omi-collector/commit/3c90b31c52474e4fadec71c609c2097a4c3aff4f))

## [0.6.14](https://github.com/j2h4u/omi-collector/compare/v0.6.13...v0.6.14) (2026-09-22)


### Fixes

* allow sealed internal Python aliases ([#110](https://github.com/j2h4u/omi-collector/issues/110)) ([d39e608](https://github.com/j2h4u/omi-collector/commit/d39e6080b4b863611dd4ad2f0a53e7780bdaad0b))

## [0.6.13](https://github.com/j2h4u/omi-collector/compare/v0.6.12...v0.6.13) (2026-09-22)


### Fixes

* verify managed Python before deployment ([#108](https://github.com/j2h4u/omi-collector/issues/108)) ([e1ce7ef](https://github.com/j2h4u/omi-collector/commit/e1ce7ef6ff0bce1539026dc2e246dba5260c09d8))

## [0.6.12](https://github.com/j2h4u/omi-collector/compare/v0.6.11...v0.6.12) (2026-09-22)


### Fixes

* anchor deployment builds to repository root ([#106](https://github.com/j2h4u/omi-collector/issues/106)) ([c3bae07](https://github.com/j2h4u/omi-collector/commit/c3bae07ad63356efeafb2a9c869debba6229b3d9))

## [0.6.11](https://github.com/j2h4u/omi-collector/compare/v0.6.10...v0.6.11) (2026-09-22)


### Fixes

* harden capture recovery and publication ([#104](https://github.com/j2h4u/omi-collector/issues/104)) ([e7f7504](https://github.com/j2h4u/omi-collector/commit/e7f7504acfa69b6ffff069809ad88e52dcbba948))

## [0.6.10](https://github.com/j2h4u/omi-collector/compare/v0.6.9...v0.6.10) (2026-09-22)


### Documentation

* add adversarial review remediation plan ([#102](https://github.com/j2h4u/omi-collector/issues/102)) ([6a09a47](https://github.com/j2h4u/omi-collector/commit/6a09a4765dedbd480aad25c71ff6a6b16bee37f2))

## [0.6.9](https://github.com/j2h4u/omi-collector/compare/v0.6.8...v0.6.9) (2026-09-22)


### Fixes

* require stable presence before automatic sync ([#100](https://github.com/j2h4u/omi-collector/issues/100)) ([0c34673](https://github.com/j2h4u/omi-collector/commit/0c346735df402baac2d00e250342381257aa9c68))

## [0.6.8](https://github.com/j2h4u/omi-collector/compare/v0.6.7...v0.6.8) (2026-09-22)


### Fixes

* report expected pendant absence as healthy ([#98](https://github.com/j2h4u/omi-collector/issues/98)) ([6e6b283](https://github.com/j2h4u/omi-collector/commit/6e6b283a7818b34fc9a44c0ca28c86fdd2d2742f))

## [0.6.7](https://github.com/j2h4u/omi-collector/compare/v0.6.6...v0.6.7) (2026-09-21)


### Fixes

* persist unattended collector operations ([#96](https://github.com/j2h4u/omi-collector/issues/96)) ([4a090df](https://github.com/j2h4u/omi-collector/commit/4a090df3f606a9de40629ee4cc5e4dde4749764c))

## [0.6.6](https://github.com/j2h4u/omi-collector/compare/v0.6.5...v0.6.6) (2026-09-21)


### Fixes

* repair existing publication ownership ([e56e61a](https://github.com/j2h4u/omi-collector/commit/e56e61a009328a5f23fea600fc2ce5abeb44d79a))


### Tests

* synchronize local contention recovery ([e56e61a](https://github.com/j2h4u/omi-collector/commit/e56e61a009328a5f23fea600fc2ce5abeb44d79a))

## [0.6.5](https://github.com/j2h4u/omi-collector/compare/v0.6.4...v0.6.5) (2026-09-21)


### Fixes

* create publication files with final mode ([6b37987](https://github.com/j2h4u/omi-collector/commit/6b37987ca6c668fda2066d9f793dcfbd7c8a3828))
* keep collector alive during local contention ([6b37987](https://github.com/j2h4u/omi-collector/commit/6b37987ca6c668fda2066d9f793dcfbd7c8a3828))
* keep new publication files private until sealed ([6b37987](https://github.com/j2h4u/omi-collector/commit/6b37987ca6c668fda2066d9f793dcfbd7c8a3828))

## [0.6.4](https://github.com/j2h4u/omi-collector/compare/v0.6.3...v0.6.4) (2026-09-20)


### Fixes

* select clock incident from full journal ([#88](https://github.com/j2h4u/omi-collector/issues/88)) ([dabff97](https://github.com/j2h4u/omi-collector/commit/dabff97fd6b5b74a56da14ea81b119b00efbc840))

## [0.6.3](https://github.com/j2h4u/omi-collector/compare/v0.6.2...v0.6.3) (2026-09-19)


### Fixes

* recover Omi timeline without reconnect ([#86](https://github.com/j2h4u/omi-collector/issues/86)) ([e1ededb](https://github.com/j2h4u/omi-collector/commit/e1ededb72f2805c15eb62f0ed0101d8fcdec77a3))

## [0.6.2](https://github.com/j2h4u/omi-collector/compare/v0.6.1...v0.6.2) (2026-09-18)


### Fixes

* resume Omi timeline publication ([#84](https://github.com/j2h4u/omi-collector/issues/84)) ([8e9c25f](https://github.com/j2h4u/omi-collector/commit/8e9c25f50e844ecad008e3ea178b73d4a76a5b79))

## [0.6.1](https://github.com/j2h4u/omi-collector/compare/v0.6.0...v0.6.1) (2026-09-18)


### Fixes

* handle unavailable BLE connection RSSI ([#82](https://github.com/j2h4u/omi-collector/issues/82)) ([af72a84](https://github.com/j2h4u/omi-collector/commit/af72a849756746add522c5a23107f8d7efcc3c47))

## [0.6.0](https://github.com/j2h4u/omi-collector/compare/v0.5.10...v0.6.0) (2026-09-18)


### Features

* report live BLE connection RSSI ([#80](https://github.com/j2h4u/omi-collector/issues/80)) ([c3704d2](https://github.com/j2h4u/omi-collector/commit/c3704d2693e89d2699c1eb20ab09ead3a7ca6edf))

## [0.5.10](https://github.com/j2h4u/omi-collector/compare/v0.5.9...v0.5.10) (2026-09-18)


### Fixes

* restore unattended collector readiness ([4441572](https://github.com/j2h4u/omi-collector/commit/4441572b2606b88f1c2d65ad3bfb7afd5994d763))


### Documentation

* add safe pendant operating routine ([#75](https://github.com/j2h4u/omi-collector/issues/75)) ([2d83fa5](https://github.com/j2h4u/omi-collector/commit/2d83fa5d77a4de68eb618a972aa77b0a36ef4f8b))
* explain Windmill pipeline boundary ([#76](https://github.com/j2h4u/omi-collector/issues/76)) ([55e9924](https://github.com/j2h4u/omi-collector/commit/55e9924aedfc8d82f032d663f99b0bb82bcc8b9f))


### Tests

* isolate systemd validation dependencies ([4441572](https://github.com/j2h4u/omi-collector/commit/4441572b2606b88f1c2d65ad3bfb7afd5994d763))

## [0.5.9](https://github.com/j2h4u/omi-collector/compare/v0.5.8...v0.5.9) (2026-09-16)


### Fixes

* deploy with shared config permissions ([#73](https://github.com/j2h4u/omi-collector/issues/73)) ([2e7a88c](https://github.com/j2h4u/omi-collector/commit/2e7a88c2a3cf55c7e2f94669859eeda1bfcba6cb))

## [0.5.8](https://github.com/j2h4u/omi-collector/compare/v0.5.7...v0.5.8) (2026-09-16)


### Fixes

* share unified config with pipeline ([39af17f](https://github.com/j2h4u/omi-collector/commit/39af17f5d2fce3d64abaee3fc635858063550bb8))


### Refactoring

* use one single-pendant configuration ([39af17f](https://github.com/j2h4u/omi-collector/commit/39af17f5d2fce3d64abaee3fc635858063550bb8))

## [0.5.7](https://github.com/j2h4u/omi-collector/compare/v0.5.6...v0.5.7) (2026-09-16)


### Documentation

* document stock pendant gotchas ([#69](https://github.com/j2h4u/omi-collector/issues/69)) ([075c483](https://github.com/j2h4u/omi-collector/commit/075c483594402b35f87402bd3738b691da27e5ae))

## [0.5.6](https://github.com/j2h4u/omi-collector/compare/v0.5.5...v0.5.6) (2026-09-15)


### Fixes

* ignore timeline generation metadata in status ([#68](https://github.com/j2h4u/omi-collector/issues/68)) ([9616c7a](https://github.com/j2h4u/omi-collector/commit/9616c7aa3c3e1251d81fcbcc27bb3b2032b61f55))
* inspect published timeline generations ([#66](https://github.com/j2h4u/omi-collector/issues/66)) ([4674133](https://github.com/j2h4u/omi-collector/commit/4674133de91c4878f639ac38f3e772f89049b759))

## [0.5.5](https://github.com/j2h4u/omi-collector/compare/v0.5.4...v0.5.5) (2026-09-15)


### Fixes

* publish normalized Omi audio timelines ([#64](https://github.com/j2h4u/omi-collector/issues/64)) ([dc29950](https://github.com/j2h4u/omi-collector/commit/dc29950c53100f14f25b543a795a2f7d9f261aed))

## [0.5.4](https://github.com/j2h4u/omi-collector/compare/v0.5.3...v0.5.4) (2026-09-15)


### Fixes

* expose clock corrections in status ([#62](https://github.com/j2h4u/omi-collector/issues/62)) ([7b5e1ef](https://github.com/j2h4u/omi-collector/commit/7b5e1ef56ebf195d3b95b41a4de554839fbbd377))

## [0.5.3](https://github.com/j2h4u/omi-collector/compare/v0.5.2...v0.5.3) (2026-09-15)


### Fixes

* persist clock correction sequence evidence ([#60](https://github.com/j2h4u/omi-collector/issues/60)) ([32c60a0](https://github.com/j2h4u/omi-collector/commit/32c60a0a4f495ffa08a3d9ade8544ac1dee53c9b))

## [0.5.2](https://github.com/j2h4u/omi-collector/compare/v0.5.1...v0.5.2) (2026-09-14)


### Fixes

* make operator status reliable and concise ([#58](https://github.com/j2h4u/omi-collector/issues/58)) ([bbe73a1](https://github.com/j2h4u/omi-collector/commit/bbe73a1f98eddc1956093214c60f06bb059df9e5))


### Maintenance

* **deps-dev:** bump the python-minor-patch group with 2 updates ([#56](https://github.com/j2h4u/omi-collector/issues/56)) ([427bd11](https://github.com/j2h4u/omi-collector/commit/427bd112669238dd58cd6a4fcaa607a0431e0810))
* **deps:** bump the github-actions group with 4 updates ([#57](https://github.com/j2h4u/omi-collector/issues/57)) ([66d35c7](https://github.com/j2h4u/omi-collector/commit/66d35c7b794607fbba3495ce7c3675c9caca27a0))

## [0.5.1](https://github.com/j2h4u/omi-collector/compare/v0.5.0...v0.5.1) (2026-09-12)


### Maintenance

* **deps-dev:** bump the python-minor-patch group across 1 directory with 3 updates ([#52](https://github.com/j2h4u/omi-collector/issues/52)) ([e3be09d](https://github.com/j2h4u/omi-collector/commit/e3be09da86a21aad4616afba40101acad134e41a))
* **deps:** bump the github-actions group with 3 updates ([#46](https://github.com/j2h4u/omi-collector/issues/46)) ([d9ba0b4](https://github.com/j2h4u/omi-collector/commit/d9ba0b45b420c2630f43aa15a80676d1dc55209f))

## [0.5.0](https://github.com/j2h4u/omi-collector/compare/v0.4.1...v0.5.0) (2026-09-12)


### Features

* unify production status reporting ([#53](https://github.com/j2h4u/omi-collector/issues/53)) ([9e3e12a](https://github.com/j2h4u/omi-collector/commit/9e3e12a738a7613f4e510e672a9ddef72da6f520))

## [0.4.1](https://github.com/j2h4u/omi-collector/compare/v0.4.0...v0.4.1) (2026-09-12)


### Maintenance

* pin local Python version ([#50](https://github.com/j2h4u/omi-collector/issues/50)) ([48f1f00](https://github.com/j2h4u/omi-collector/commit/48f1f00cf2205f06f77bb34e5c6d093022284921))

## [0.4.0](https://github.com/j2h4u/omi-collector/compare/v0.3.2...v0.4.0) (2026-09-08)


### Features

* add operator status summary ([#47](https://github.com/j2h4u/omi-collector/issues/47)) ([9780fe5](https://github.com/j2h4u/omi-collector/commit/9780fe58acf25f17f6b69a1c648d7baf203bbe3d))

## [0.3.2](https://github.com/j2h4u/omi-collector/compare/v0.3.1...v0.3.2) (2026-09-06)


### Fixes

* avoid readonly deploy variable collision ([#43](https://github.com/j2h4u/omi-collector/issues/43)) ([fbcdc48](https://github.com/j2h4u/omi-collector/commit/fbcdc48c691dbbd3560c5181cdee0129d6ae7e64))

## [0.3.1](https://github.com/j2h4u/omi-collector/compare/v0.3.0...v0.3.1) (2026-09-06)


### Maintenance

* add maintainer release deployer ([#41](https://github.com/j2h4u/omi-collector/issues/41)) ([fb898b6](https://github.com/j2h4u/omi-collector/commit/fb898b6a1d2304e08ed11964305b7369dd2835bd))

## [0.3.0](https://github.com/j2h4u/omi-collector/compare/v0.2.12...v0.3.0) (2026-09-06)


### Features

* expose total and remaining transfer bytes ([ccaa994](https://github.com/j2h4u/omi-collector/commit/ccaa994063c321ddf0284bdd996632ef4a09dc88))


### Fixes

* record RSSI before BLE sessions finish ([ccaa994](https://github.com/j2h4u/omi-collector/commit/ccaa994063c321ddf0284bdd996632ef4a09dc88))

## [0.2.12](https://github.com/j2h4u/omi-collector/compare/v0.2.11...v0.2.12) (2026-09-06)


### Fixes

* defer maintenance while device lock is busy ([#37](https://github.com/j2h4u/omi-collector/issues/37)) ([a8bc6bf](https://github.com/j2h4u/omi-collector/commit/a8bc6bf0d3167d531d3bc1def0fee27de1ef23e0))

## [0.2.11](https://github.com/j2h4u/omi-collector/compare/v0.2.10...v0.2.11) (2026-09-04)


### Fixes

* harden bundle validation and shutdown ([#35](https://github.com/j2h4u/omi-collector/issues/35)) ([e02be8e](https://github.com/j2h4u/omi-collector/commit/e02be8e10e1f05e137a76424ffd57e281c7a36e2))

## [0.2.10](https://github.com/j2h4u/omi-collector/compare/v0.2.9...v0.2.10) (2026-09-04)


### Documentation

* remove completed architecture plans ([#33](https://github.com/j2h4u/omi-collector/issues/33)) ([6707b82](https://github.com/j2h4u/omi-collector/commit/6707b828a5373e5327e34f52d351e86afaef2879))

## [0.2.9](https://github.com/j2h4u/omi-collector/compare/v0.2.8...v0.2.9) (2026-09-04)


### Fixes

* release writer lifecycle hardening ([#31](https://github.com/j2h4u/omi-collector/issues/31)) ([77110fd](https://github.com/j2h4u/omi-collector/commit/77110fd6312567924feee3763939345838168075))

## [0.2.8](https://github.com/j2h4u/omi-collector/compare/v0.2.7...v0.2.8) (2026-09-04)


### Refactoring

* make writer lifecycle explicit ([#29](https://github.com/j2h4u/omi-collector/issues/29)) ([50f8b42](https://github.com/j2h4u/omi-collector/commit/50f8b42e9575ebb92b7e43431261e3c1fafd9b32))

## [0.2.7](https://github.com/j2h4u/omi-collector/compare/v0.2.6...v0.2.7) (2026-09-04)


### Fixes

* review submitted PR dependencies ([#27](https://github.com/j2h4u/omi-collector/issues/27)) ([167f234](https://github.com/j2h4u/omi-collector/commit/167f2347a7f533eccf67d2869ffcd6ade3f3a7bf))

## [0.2.6](https://github.com/j2h4u/omi-collector/compare/v0.2.5...v0.2.6) (2026-09-04)


### Fixes

* attest automated release checks ([#26](https://github.com/j2h4u/omi-collector/issues/26)) ([3b6d85b](https://github.com/j2h4u/omi-collector/commit/3b6d85b548428e04fbb605e4a5565ce425a38515))
* make presence scheduling race-safe ([33b6755](https://github.com/j2h4u/omi-collector/commit/33b67551a6bb52baa4c4d008078a5ec1e4e9d143))


### Documentation

* design explicit presence state machine ([33b6755](https://github.com/j2h4u/omi-collector/commit/33b67551a6bb52baa4c4d008078a5ec1e4e9d143))

## [0.2.5](https://github.com/j2h4u/omi-collector/compare/v0.2.4...v0.2.5) (2026-09-04)


### Fixes

* build deployments at their final path ([#22](https://github.com/j2h4u/omi-collector/issues/22)) ([7772fe6](https://github.com/j2h4u/omi-collector/commit/7772fe630aa6184e2d101b606f9a58e8087ffcfb))

## [0.2.4](https://github.com/j2h4u/omi-collector/compare/v0.2.3...v0.2.4) (2026-09-04)


### Fixes

* harden collector for unattended operation ([#19](https://github.com/j2h4u/omi-collector/issues/19)) ([3ec4b06](https://github.com/j2h4u/omi-collector/commit/3ec4b06db0f1ec7932a4570fa0988be5ad2c141c))
* keep quality metrics private ([#21](https://github.com/j2h4u/omi-collector/issues/21)) ([829d2f3](https://github.com/j2h4u/omi-collector/commit/829d2f38124549d9a04317d72e40be7e63ee22b1))

## [0.2.3](https://github.com/j2h4u/omi-collector/compare/v0.2.2...v0.2.3) (2026-09-03)


### Documentation

* complete final collector audit ([#18](https://github.com/j2h4u/omi-collector/issues/18)) ([103c526](https://github.com/j2h4u/omi-collector/commit/103c52655d7d37f1e75168efad8f37f95bc4dad8))


### Refactoring

* simplify collector state and maintenance ([#16](https://github.com/j2h4u/omi-collector/issues/16)) ([c43c1b3](https://github.com/j2h4u/omi-collector/commit/c43c1b310d3d625c9ab9fbae3e9566dc7c9a92b9))

## [0.2.2](https://github.com/j2h4u/omi-collector/compare/v0.2.1...v0.2.2) (2026-09-03)


### Fixes

* reduce absent pendant connection attempts ([#14](https://github.com/j2h4u/omi-collector/issues/14)) ([95d593a](https://github.com/j2h4u/omi-collector/commit/95d593a1832ce48b4b8be3fe7efffa0c44e5895c))

## [0.2.1](https://github.com/j2h4u/omi-collector/compare/v0.2.0...v0.2.1) (2026-09-03)


### Fixes

* fail closed on malformed recovery evidence ([#11](https://github.com/j2h4u/omi-collector/issues/11)) ([0fdc63f](https://github.com/j2h4u/omi-collector/commit/0fdc63fda3fad9be6a857c58e2172c6fe4560b94))
* quarantine unusable recovery evidence ([#12](https://github.com/j2h4u/omi-collector/issues/12)) ([74b71bd](https://github.com/j2h4u/omi-collector/commit/74b71bd9b201dda592826c7c7c3b080135ccb5d9))


### CI

* streamline release pull requests ([#13](https://github.com/j2h4u/omi-collector/issues/13)) ([dda8750](https://github.com/j2h4u/omi-collector/commit/dda8750d22ca41ba0c4296327e753a5a00599e67))


### Documentation

* explain stock firmware audio loss ([#8](https://github.com/j2h4u/omi-collector/issues/8)) ([891cf24](https://github.com/j2h4u/omi-collector/commit/891cf24e0f8155cf002f611b710f07873b202e53))


### Refactoring

* simplify collector storage layout ([#10](https://github.com/j2h4u/omi-collector/issues/10)) ([7ee4583](https://github.com/j2h4u/omi-collector/commit/7ee4583635662e71d23ab4b572a1a1582b904857))

## [0.2.0](https://github.com/j2h4u/omi-collector/compare/v0.1.0...v0.2.0) (2026-09-02)


### Features

* record transfer quality evidence ([e5d1de3](https://github.com/j2h4u/omi-collector/commit/e5d1de30d14d9b574748ba08856637a90866f634))


### Fixes

* classify release validators as first party ([e5d1de3](https://github.com/j2h4u/omi-collector/commit/e5d1de30d14d9b574748ba08856637a90866f634))
* fetch locked dependencies during deployment ([#5](https://github.com/j2h4u/omi-collector/issues/5)) ([d93da2a](https://github.com/j2h4u/omi-collector/commit/d93da2a45b604c041b845f6ef09fa25f74e70255))
* publish only sealed capture artifacts ([#4](https://github.com/j2h4u/omi-collector/issues/4)) ([56515ca](https://github.com/j2h4u/omi-collector/commit/56515ca95ffa17cdad71201fba188aa3d7fe5284))
* verify release and deployment provenance ([e5d1de3](https://github.com/j2h4u/omi-collector/commit/e5d1de30d14d9b574748ba08856637a90866f634))


### CI

* automate releases and deployment provenance ([e5d1de3](https://github.com/j2h4u/omi-collector/commit/e5d1de30d14d9b574748ba08856637a90866f634))


### Documentation

* describe downstream VAD pipeline ([#3](https://github.com/j2h4u/omi-collector/issues/3)) ([f9aba5e](https://github.com/j2h4u/omi-collector/commit/f9aba5ef919b2c75dde926649af54430c2b53aab))

## [0.1.0](https://github.com/j2h4u/omi-collector/releases/tag/v0.1.0) (2026-08-31)

Initial public release.
