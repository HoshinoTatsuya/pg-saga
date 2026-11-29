import { SagaStepRejectedError } from './saga-step-rejected.error';

describe('SagaStepRejectedError.is', () => {
  it('recognizes a refusal from another copy of the package (the Symbol.for mark), not only by instanceof', () => {
    // A class of "another copy": the same mark contract, a different constructor.
    const foreign = Object.assign(new Error('card declined'), {
      [Symbol.for('@hoshinotatsuya/pg-saga:step-rejected')]: true,
    });
    expect(foreign instanceof SagaStepRejectedError).toBe(false);
    expect([
      SagaStepRejectedError.is(foreign),
      SagaStepRejectedError.is(new SagaStepRejectedError('out of stock')),
      SagaStepRejectedError.is(new Error('ordinary')),
      SagaStepRejectedError.is(null),
      SagaStepRejectedError.is('a string'),
    ]).toEqual([true, true, false, false, false]);
  });

  it('a final refusal wrapped by a transport (a cause chain) is final too', () => {
    const wrapped = new Error('transport: the participant replied with a refusal', {
      cause: new Error('client', { cause: new SagaStepRejectedError('card declined') }),
    });
    expect([
      SagaStepRejectedError.is(wrapped),
      SagaStepRejectedError.is(new Error('x', { cause: 'y' })),
    ]).toEqual([true, false]);
  });
});
