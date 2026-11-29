/**
 * What a step adds to the context: an output object (a literal type, an interface,
 * a class instance, its own fields after JSON) or nothing (`void`).
 */
export type SagaStepOutput<Out> = Out extends object ? Out : Record<never, never>;
