import assert from 'node:assert/strict';
import { test } from 'node:test';
import { criterionStatuses } from '../../../scripts/native-contract.mjs';
import { blockedA7Location } from '../../../scripts/platform-diagnostics.mjs';

const locations=['write_disabled_config','validate_disabled_config','uninstall','archive_regular_file'];
const entered=location=>({criteria:{A6:{status:criterionStatuses.A6},A7:{status:'not_exercised'}},diagnostics:{a7Location:location}});

test('blocked A7 exports only the four fixed locations after A6 passed',()=>{
  for(const location of locations) {
    const journey=entered(location);
    Object.assign(journey,{failures:[{message:'arbitrary failure details'}],commands:[{label:'arbitrary command',args:['arbitrary argument'],output:'arbitrary output',timedOut:true}],root:'arbitrary root',at:123});
    journey.diagnostics.extra='arbitrary diagnostics';
    assert.deepEqual({a7Location:blockedA7Location(journey)},{a7Location:location});
    // Missing command rows establish neither a different location nor an outcome.
    delete journey.commands;
    assert.equal(blockedA7Location(journey),location);
  }
});

test('blocked A7 rejects invalid and spoofed location values without copying content',()=>{
  const invalid=[undefined,null,false,7,{},[],['uninstall'],{toString:()=> 'uninstall'},new String('uninstall'),'','UNINSTALL','uninstall\n','prefix uninstall','uninstall:timeout','timeout','write_disabled_config arbitrary details'];
  for(const value of invalid) assert.equal(blockedA7Location(entered(value)),null);
  for(const location of locations) {
    const journey=entered(undefined);
    journey.failures=[{message:location}];
    journey.commands=[{label:location,timedOut:true}];
    journey.diagnostics.policy=location;
    assert.equal(blockedA7Location(journey),null);
  }
});

test('blocked A7 hides stale or spoofed locations before A7 entry and after completion',()=>{
  assert.equal(blockedA7Location(),null);
  assert.equal(blockedA7Location({}),null);
  for(const location of locations) {
    const notEntered=entered(undefined);
    assert.equal(blockedA7Location(notEntered),null);
    for(const status of [undefined,null,'not_exercised','not_passed','passed',criterionStatuses.A6+' arbitrary details']) {
      const journey=entered(location);journey.criteria.A6.status=status;
      assert.equal(blockedA7Location(journey),null);
    }
    for(const status of [undefined,null,criterionStatuses.A7,'not_passed','arbitrary status']) {
      const journey=entered(location);journey.criteria.A7.status=status;
      assert.equal(blockedA7Location(journey),null);
    }
    const noA6=entered(location);delete noA6.criteria.A6;
    const noA7=entered(location);delete noA7.criteria.A7;
    assert.equal(blockedA7Location(noA6),null);
    assert.equal(blockedA7Location(noA7),null);
  }
});
