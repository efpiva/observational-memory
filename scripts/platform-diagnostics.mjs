import { criterionStatuses } from './native-contract.mjs';

// A location is evidence of entry, not a diagnosis or command outcome.
export function blockedA7Location(journey) {
  if (journey?.criteria?.A6?.status !== criterionStatuses.A6 || journey?.criteria?.A7?.status !== 'not_exercised') return null;
  switch (journey?.diagnostics?.a7Location) {
    case 'write_disabled_config': return 'write_disabled_config';
    case 'validate_disabled_config': return 'validate_disabled_config';
    case 'uninstall': return 'uninstall';
    case 'archive_regular_file': return 'archive_regular_file';
    default: return null;
  }
}
