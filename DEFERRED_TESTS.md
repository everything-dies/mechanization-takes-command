# Deferred way-B tests

Decision D-52 of the specification: milestone M0 copies only the way-B tests that need no store. This file names each way-B test that M0 did not copy.

## Deferred to M1

Each test here runs again in M1, on the PostgreSQL adapter. The gate of M1 requires this table to be empty.

| Test | Way-B file | Reason | M1 task |
|---|---|---|---|

## Replaced, not ported

These tests check the checkout features of way B, not the framework. The new module has no checkout features. The parking examples of tasks P1-F03 and P1-F04 (M2) check the same behaviours with parking entities.

| Test | Way-B file | Reason | Replaced by | Covered by |
|---|---|---|---|---|
| `TestTheRequestPipeline` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) | `TestTheTariffApprovalRequestPipeline` |
| `TestTheSameKeyCapturesOnce` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) | `TestTheSameKeyApprovesATariffOnce` |
| `TestAProviderOutageIsRetriedAndAFailureLeavesNoTrace` | `checkout/arms/b/features/capture-payment/feature_test.go` | Needs the checkout capture feature and its stored payment and outbox fixtures. | P1-F03 or P1-F04 (M2) | `TestRateOptimizerRetriesWithoutChangingParkingState` |
| `TestAStaleVersionIsRefusedAndNoUpdateIsLost` | `checkout/arms/b/features/change-address/feature_test.go` | Needs the checkout address feature and versioned order rows. | P1-F03 or P1-F04 (M2) | `TestAStaleDailyCapIsRefusedAndNoUpdateIsLost` |
| `TestTwoHundredBuyersForFiftySeats` | `checkout/arms/b/features/hold-seats/feature_test.go` | Needs the checkout seat feature and transactional inventory. | P1-F03 or P1-F04 (M2) | `TestTwoHundredFacilitiesClaimFiftyPilotPlaces` |
| `TestTheRateLimitIsPerKeyAndRefills` | `checkout/arms/b/features/import-catalogue/feature_test.go` | Needs the checkout catalogue feature and its background import fixture. | P1-F03 or P1-F04 (M2) | `TestFacilityImportRateLimitIsPerKeyAndRefills` |
| `TestAFullBufferRefusesAndNothingAcceptedIsLost` | `checkout/arms/b/features/import-catalogue/feature_test.go` | Needs the checkout catalogue feature and persisted partner products. | P1-F03 or P1-F04 (M2) | `TestAFullFacilityImportBufferRefusesAndDrains` |
| `TestAnEventDeliveredThreeTimesHasOneEffectAndPoisonGoesToTheDeadLetters` | `checkout/arms/b/features/payment-events/feature_test.go` | Needs the checkout payment consumer, stored payments and dead letters. | P1-F03 or P1-F04 (M2) | `TestThreePromotionDeliveriesHaveOneEffectAndPoisonIsDeadLettered` |
| `TestAnOrderIsPlacedOnceAndReachesTheCustomersList` | `checkout/arms/b/features/place-order/feature_test.go` | Needs the checkout order saga and its persisted saga, order and event state. | P1-F03 or P1-F04 (M2) | `TestAPromotionActivatesOnceAndReachesPilotHistory` |
| `TestAFailedShipmentUndoesThePaymentAndTheStock` | `checkout/arms/b/features/place-order/feature_test.go` | Needs the checkout order saga and its persisted saga, order and event state. | P1-F03 or P1-F04 (M2) | `TestDeclinedPromotionCompensatesFundingAndCapacity` |
| `TestRecommendationsAreOptionalAndThePriceIsNot` | `checkout/arms/b/features/show-product/feature_test.go` | Needs the checkout product feature and its scripted catalogue fixture. | P1-F03 or P1-F04 (M2) | `TestOptionalRateEstimateDegradesAndRequiredPriceFails` |
| `TestTheBreakerOpensAndFailsFast` | `checkout/arms/b/features/show-product/feature_test.go` | Needs the checkout product feature and its scripted catalogue fixture. | P1-F03 or P1-F04 (M2) | `TestRateOptimizerBreakerOpensAndFailsFast` |
| `TestTheViewAppliesEventsOnceAndInOrder` | `checkout/arms/b/service/service_test.go` | Needs the checkout service, queue delivery and persisted projection rows. | P1-F03 or P1-F04 (M2) | `TestPilotHistoryAppliesEventsOnceAndInSequence` |
