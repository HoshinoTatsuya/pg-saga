import { identifier } from '../config/config-identifier';
import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import type { SagaIndexNames } from '../types/saga-index-names.type';
import type { SagaTablesOptions } from '../types/saga-tables-options.type';

/**
 * Table names and the names of constraints and indexes: given (`indexNames`) or
 * derived from the table name. A derived name longer than 63 bytes is refused with
 * a hint: Postgres would silently truncate it, and the schema check would look for an index
 * that does not exist under that name. A given name follows the same naming rule as the tables;
 * an unknown `indexNames` key is refused (a typo would silently bring back the
 * derived name). Coinciding names in one namespace are refused here, not
 * in the middle of a migration: tables, indexes and primary keys share the schema
 * namespace, the journal constraints share the table namespace.
 */
export const sagaTableNamesOf = (options: SagaTablesOptions) => {
  const instances = identifier('instances', options?.instances);
  const journal = identifier('journal', options?.journal);
  if (instances === journal) {
    throw new SagaConfigError('journal', 'matches the instances table name');
  }
  const schema = options?.schema === undefined ? undefined : identifier('schema', options.schema);
  const derived: SagaIndexNames = {
    instancesPkey: `${instances}_pkey`,
    instancesStatusIdx: `${instances}_status_updated_idx`,
    instancesCreatedIdx: `${instances}_created_idx`,
    instancesMoveIdx: `${instances}_status_move_idx`,
    instancesStateCheck: `${instances}_state_check`,
    journalPkey: `${journal}_pkey`,
    journalSagaFkey: `${journal}_saga_id_fkey`,
    journalSagaIdx: `${journal}_saga_idx`,
    journalPhaseCheck: `${journal}_phase_check`,
  };
  const given = options?.indexNames ?? {};
  if (typeof given !== 'object' || given === null) {
    throw new SagaConfigError('indexNames', 'an object of index and constraint names');
  }
  for (const key of Object.keys(given)) {
    if (!Object.hasOwn(derived, key)) {
      throw new SagaConfigError(
        `indexNames.${key}`,
        `an unknown name; available: ${Object.keys(derived).join(', ')}`,
      );
    }
  }
  const names = { ...derived };
  for (const key of Object.keys(derived) as Array<keyof SagaIndexNames>) {
    const value = given[key];
    if (value !== undefined) {
      names[key] = identifier(`indexNames.${key}`, value);
    } else if (Buffer.byteLength(derived[key]) > SAGA_LIMIT.identifierBytes) {
      throw new SagaConfigError(
        key,
        `the derived name is longer than ${SAGA_LIMIT.identifierBytes} bytes: ${derived[key]}; set indexNames.${key}`,
      );
    }
  }
  const distinct = (fields: Readonly<Record<string, string>>): void => {
    const seen = new Map<string, string>();
    for (const [field, name] of Object.entries(fields)) {
      const first = seen.get(name);
      if (first !== undefined) {
        throw new SagaConfigError(field, `name ${name} is already taken (${first})`);
      }
      seen.set(name, field);
    }
  };
  distinct({
    instances,
    journal,
    instancesPkey: names.instancesPkey,
    instancesStatusIdx: names.instancesStatusIdx,
    instancesCreatedIdx: names.instancesCreatedIdx,
    instancesMoveIdx: names.instancesMoveIdx,
    journalPkey: names.journalPkey,
    journalSagaIdx: names.journalSagaIdx,
  });
  distinct({ instancesPkey: names.instancesPkey, instancesStateCheck: names.instancesStateCheck });
  distinct({
    journalPkey: names.journalPkey,
    journalSagaFkey: names.journalSagaFkey,
    journalPhaseCheck: names.journalPhaseCheck,
  });
  return { instances, journal, ...names, schema };
};
