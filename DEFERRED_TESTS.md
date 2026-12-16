# Deferred way-B tests

Decision D-52 of the specification: milestone M0 copies only the way-B tests that need no store. This file names each way-B test that M0 did not copy.

## Deferred to M1

Each test here runs again in M1, on the PostgreSQL adapter. The gate of M1 requires this table to be empty.

| Test | Way-B file | Reason | M1 task |
|---|---|---|---|
| `TestOnceRunsTheWorkOnceUnderConcurrency` | `checkout/arms/b/factory/factory_test.go` | Needs transactional storage to serialize concurrent requests with the same key. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestOnceRefusesTheSameKeyForADifferentRequestAndIsolatesTenants` | `checkout/arms/b/factory/factory_test.go` | Needs persisted request fingerprints and tenant-scoped idempotency records. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestConsumerHandlesARedeliveredMessageOnce` | `checkout/arms/b/factory/queues_test.go` | Needs transactional storage for consumer deduplication and handler writes. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestConsumerSendsPoisonToTheDeadLetterQueueAtOnceAndRetriesOthersUpToTheLimit` | `checkout/arms/b/factory/queues_test.go` | Needs transactional handling attempts and a queue that records dead letters. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestConsumerIsolatesTenantsAndRefusesAMessageWithoutOne` | `checkout/arms/b/factory/queues_test.go` | Needs tenant-scoped deduplication and a queue that records dead letters. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestProjectionAppliesEventsOnceAndInOrderAndAReplayGivesTheSameView` | `checkout/arms/b/factory/queues_test.go` | Needs transactional storage for projection state and replay. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestSagaEndpointPreservesJSONAnswerBytesOnReplay` | `checkout/arms/b/factory/saga_test.go` | Needs persisted HTTP answers to check byte-for-byte replay. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTheSagaCompletesAndRunsIndependentStepsInParallel` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga steps, order writes and queued events. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTheSameKeyRunsTheSagaOnce` | `checkout/arms/b/factory/saga_test.go` | Needs transactional storage for concurrent idempotent saga runs. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTheSameKeyInTwoTenantsIsTwoSagasWithTheirOwnStepKeys` | `checkout/arms/b/factory/saga_test.go` | Needs persisted tenant-scoped saga runs and step keys. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestAFailureAtEachStepUndoesTheDoneStepsInReverseOnce` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga and compensation state, order writes and queued events. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestAFailedFinishUndoesEveryStep` | `checkout/arms/b/factory/saga_test.go` | Needs a store that can fail the finish write and a queue for outbox assertions. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestATransientFailureIsRetriedInsideTheStep` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga state while retrying the step. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTheDeadlineStopsTheSagaAndUndoesIt` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga and compensation state across the deadline. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestRetriesStopAtTheSagaDeadline` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga state while retrying against the deadline. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestACrashAtEachPointIsFinishedByRecoverWithoutASecondEffect` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga, order and outbox state across recovery. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestACrashDuringTheUndosIsFinishedByRecoverWithEachUndoOnce` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga and compensation state across recovery. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestRecoverUndoesARunWhoseDeadlinePassedDuringTheCrash` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga state across the deadline and recovery. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestAnUndoThatKeepsFailingIsRetriedByRecoverAndDoneUndosDoNotRunAgain` | `checkout/arms/b/factory/saga_test.go` | Needs persisted compensation progress across repeated recovery. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTheUndosFinishWhenTheClientGoesAway` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga and compensation state after client cancellation. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestRecoverUndoesARunThatCrashedInFinishAfterItsDeadline` | `checkout/arms/b/factory/saga_test.go` | Needs persisted saga and order state across a finish crash. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestNoStepStartsAfterAFailure` | `checkout/arms/b/factory/saga_test.go` | Needs a transactional store to run and persist the failed saga. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestRecoverFindsRunsInEveryTenantAndKeepsThemApart` | `checkout/arms/b/factory/saga_test.go` | Needs tenant-scoped persisted saga, order and outbox state. | P3-T-01, on `storetest.New(t)` (P3-T-03) |
| `TestTwoParallelStepsThatChangeTheSameFieldFail` | `checkout/arms/b/factory/saga_test.go` | Needs a transactional store to run and persist the failed saga. | P3-T-01, on `storetest.New(t)` (P3-T-03) |

## Replaced, not ported

These tests check the checkout features of way B, not the framework. The new module has no checkout features. The parking examples of tasks P1-F03 and P1-F04 (M2) check the same behaviours with parking entities.

| Test | Way-B file | Reason | Replaced by |
|---|---|---|---|
| `TestTheRequestPipeline` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) |
| `TestTheSameKeyCapturesOnce` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) |
| `TestAProviderOutageIsRetriedAndAFailureLeavesNoTrace` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) |
| `TestAStaleVersionIsRefusedAndNoUpdateIsLost` | `checkout/arms/b/features/change-address/feature_test.go` | Needs the checkout address feature and versioned order rows. | P1-F03 or P1-F04 (M2) |
| `TestTwoHundredBuyersForFiftySeats` | `checkout/arms/b/features/hold-seats/feature_test.go` | Needs the checkout seat feature and transactional inventory. | P1-F03 or P1-F04 (M2) |
| `TestTheRateLimitIsPerKeyAndRefills` | `checkout/arms/b/features/import-catalogue/feature_test.go` | Needs the checkout catalogue feature and its background import fixture. | P1-F03 or P1-F04 (M2) |
| `TestAFullBufferRefusesAndNothingAcceptedIsLost` | `checkout/arms/b/features/import-catalogue/feature_test.go` | Needs the checkout catalogue feature and persisted partner products. | P1-F03 or P1-F04 (M2) |
| `TestAnEventDeliveredThreeTimesHasOneEffectAndPoisonGoesToTheDeadLetters` | `checkout/arms/b/features/payment-events/feature_test.go` | Needs the checkout payment consumer, stored payments and dead letters. | P1-F03 or P1-F04 (M2) |
| `TestAnOrderIsPlacedOnceAndReachesTheCustomersList` | `checkout/arms/b/features/place-order/feature_test.go` | Needs the checkout order saga and its persisted saga, order and event state. | P1-F03 or P1-F04 (M2) |
| `TestAFailedShipmentUndoesThePaymentAndTheStock` | `checkout/arms/b/features/place-order/feature_test.go` | Needs the checkout order saga and its persisted saga, order and event state. | P1-F03 or P1-F04 (M2) |
| `TestRecommendationsAreOptionalAndThePriceIsNot` | `checkout/arms/b/features/show-product/feature_test.go` | Needs the checkout product feature and its scripted catalogue fixture. | P1-F03 or P1-F04 (M2) |
| `TestTheBreakerOpensAndFailsFast` | `checkout/arms/b/features/show-product/feature_test.go` | Needs the checkout product feature and its scripted catalogue fixture. | P1-F03 or P1-F04 (M2) |
| `TestTheViewAppliesEventsOnceAndInOrder` | `checkout/arms/b/service/service_test.go` | Needs the checkout service, queue delivery and persisted projection rows. | P1-F03 or P1-F04 (M2) |
