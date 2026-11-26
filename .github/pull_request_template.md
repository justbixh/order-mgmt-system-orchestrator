## What changed

<!-- One or two sentences. -->

## Coordination style

This system is an orchestration (see "Keeping it an orchestration" in the README). Tick one:

- [ ] `Coordination: orchestration`: the flow lives in `OrderSagaOrchestrator`, participants only obey commands from their own `*-commands` topic, commands are imperatives and replies are past-tense facts, no service calls another.
- [ ] `Coordination: choreography (reason)`: this change deliberately departs from those rules. Reason:

If the flow changed, also update `docs/order-flow.html`:

- [ ] Diagrams and "Orchestration" labels are still accurate (or not applicable).
