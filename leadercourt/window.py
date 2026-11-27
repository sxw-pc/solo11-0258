import json
from .store import act,one,many
from .lease import current

# ---------------------------------------------------------------------------
# Pure, deterministic whole-group scheduling model.
#
# A change is a chain of predecessor steps followed by one successor step.
#   * confirmed predecessors are fixed points: their slot and time are locked.
#   * unconfirmed predecessors must exclusively occupy one contiguous segment.
#   * the successor can only be placed after that segment ends.
#   * a change needing rollback cover also reserves the slot immediately after
#     the successor, and that backup slot must sit in a different fault group.
# No two changes ever share a slot; slots whose step is dispatched but not yet
# confirmed stay occupied and are not released early.
# ---------------------------------------------------------------------------

def _eligible(slot, groups):
    return groups is None or slot['fault_group'] in groups

def _pack_change(ch, slots, free_ids):
    """Every feasible packing for one change on the current free-slot set.

    Returns a list of allocations: [(slot_id, role, action_step_id), ...].
    Returns None when no packing exists; callers derive the concrete reason.
    """
    by_id={s['id']:s for s in slots}
    if ch['blocked']:
        return None
    fixed_pos=[by_id[sid]['position'] for sid in ch['fixed_slots']]
    inflight_pos=[by_id[sid]['position'] for sid in ch['inflight_slots']]
    locked_pos=fixed_pos+inflight_pos
    last_locked=max(locked_pos, default=-1)
    k=len(ch['pending_preds'])
    segment_choices=[()]
    if k:
        segment_choices=[]
        for start in range(len(slots)-k+1):
            cand=slots[start:start+k]
            positions=[s['position'] for s in cand]
            if positions!=list(range(positions[0],positions[0]+k)):
                continue  # contiguous means consecutive slot positions
            if min(positions)<=last_locked:
                continue
            if not all(s['id'] in free_ids and _eligible(s,ch['groups']) for s in cand):
                continue
            unconf=sorted(inflight_pos+positions)  # in-flight + new segment = one exclusive run
            if unconf!=list(range(unconf[0],unconf[0]+len(unconf))):
                continue
            segment_choices.append(tuple(s['id'] for s in cand))
        if not segment_choices:
            return None
    out=[]
    for seg in segment_choices:
        seg_end=max([by_id[i]['position'] for i in seg], default=last_locked)
        for succ in slots:
            if succ['position']<=seg_end or succ['id'] not in free_ids or not _eligible(succ,ch['groups']):
                continue
            if ch['needs_rollback']:
                backup=next((s for s in slots if s['position']==succ['position']+1),None)
                if not backup or backup['id'] not in free_ids or not _eligible(backup,ch['groups']) or backup['fault_group']==succ['fault_group']:
                    continue
            else:
                backup=None
            alloc=[]
            for sid in ch['fixed_slots']+ch['inflight_slots']:
                alloc.append((sid,'predecessor',ch['locked_step_by_slot'][sid]))
            for i,sid in enumerate(seg):
                alloc.append((sid,'predecessor',ch['pending_preds'][i]))
            alloc.append((succ['id'],'successor',ch['successor']))
            if backup:
                alloc.append((backup['id'],'backup',None))
            out.append(alloc)
    return out or None

def _better(candidate, best, priority_levels):
    if best is None:
        return True
    for pr in priority_levels:
        if candidate['counts'].get(pr,0)!=best['counts'].get(pr,0):
            return candidate['counts'].get(pr,0)>best['counts'].get(pr,0)
    if len(candidate['picked'])!=len(best['picked']):
        return len(candidate['picked'])>len(best['picked'])
    cids_c=tuple(sorted(cid for cid,_ in candidate['picked']))
    cids_b=tuple(sorted(cid for cid,_ in best['picked']))
    if cids_c!=cids_b:
        return cids_c<cids_b
    pos_c=tuple(sorted(candidate['slot_pos'][sid] for _,alloc in candidate['picked'] for sid,_,_ in alloc))
    pos_b=tuple(sorted(best['slot_pos'][sid] for _,alloc in best['picked'] for sid,_,_ in alloc))
    return pos_c<pos_b

def solve(changes, slots, free_ids, priority_levels, reserve_group=None):
    """Maximize whole-group changes by declared priority; deterministic ties.

    Already-signed changes arrive with their slots removed from free_ids.
    Reserve mode additionally requires one free slot of reserve_group to
    survive at handoff. The concrete slots chosen are the solver's decision,
    never configuration's.
    """
    order=sorted(changes, key=lambda c:(-c['priority'], c['id']))
    prio_of={c['id']:c['priority'] for c in order}
    best=None
    def leaf(picked, free):
        if reserve_group is not None and not any(s['fault_group']==reserve_group and s['id'] in free for s in slots):
            return
        counts={}
        for cid,_ in picked:
            counts[prio_of[cid]]=counts.get(prio_of[cid],0)+1
        cand={'picked':picked,'free':free,'counts':counts,'slot_pos':{s['id']:s['position'] for s in slots}}
        nonlocal best
        if _better(cand,best,priority_levels):
            best=cand
    def dfs(i, picked, free):
        if i==len(order):
            leaf(picked, free); return
        ch=order[i]
        dfs(i+1, picked, free)  # leave unsigned
        for alloc in (_pack_change(ch, slots, free) or []):
            used={sid for sid,_,_ in alloc}
            dfs(i+1, picked+[(ch['id'],alloc)], free-used)
    dfs(0, [], set(free_ids))
    return best

def unsigned_reason(ch, slots, free_ids, reserve_group=None):
    """The real constraint that blocks a change with the slots left over."""
    if ch['blocked']=='failed':
        return 'predecessor_failed'
    by_id={s['id']:s for s in slots}
    fixed_pos=[by_id[sid]['position'] for sid in ch['fixed_slots']]
    inflight_pos=[by_id[sid]['position'] for sid in ch['inflight_slots']]
    last_locked=max(fixed_pos+inflight_pos, default=-1)
    k=len(ch['pending_preds'])
    segment_ok=False
    if k==0:
        segment_ok=True
    else:
        for start in range(len(slots)-k+1):
            cand=slots[start:start+k]
            positions=[s['position'] for s in cand]
            if positions!=list(range(positions[0],positions[0]+k)) or min(positions)<=last_locked:
                continue
            if all(s['id'] in free_ids and _eligible(s,ch['groups']) for s in cand):
                unconf=sorted(inflight_pos+positions)
                if unconf==list(range(unconf[0],unconf[0]+len(unconf))):
                    segment_ok=True;break
        if not segment_ok:
            return 'no_contiguous_predecessor_segment'
    seg_end=last_locked
    for succ in slots:
        if succ['position']<=seg_end or succ['id'] not in free_ids or not _eligible(succ,ch['groups']):
            continue
        if not ch['needs_rollback']:
            break
        backup=next((s for s in slots if s['position']==succ['position']+1),None)
        if backup and backup['id'] in free_ids and _eligible(backup,ch['groups']) and backup['fault_group']!=succ['fault_group']:
            break
    else:
        return 'no_rollback_backup_slot' if ch['needs_rollback'] else 'no_successor_slot'
    if reserve_group is not None:
        packings=_pack_change(ch, slots, free_ids) or []
        def keeps_reserve(alloc):
            return any(s['fault_group']==reserve_group and s['id'] in free_ids-{sid for sid,_,_ in alloc} for s in slots)
        if packings and not any(keeps_reserve(a) for a in packings):
            return 'reserve_group_protected'
    return 'higher_priority_takes_precedence'

def naive_greedy(changes, slots, free_ids):
    """Stepwise earliest-free-slot matching: the deliberately naive baseline.

    It ignores segment contiguity, the different-group backup rule and fixed
    predecessors, so it can hand out a rollback slot or overrun a fixed point.
    """
    by_id={s['id']:s for s in slots}
    free=set(free_ids); assignments=[]; violations=[]
    for ch in sorted(changes, key=lambda c:(-c['priority'], c['id'])):
        used=[]; abort=False
        # The naive matcher has no fixed-point concept: a confirmed predecessor
        # parked at a locked slot is invisible to it, and earliest-free filling
        # can land on that same fixed position (a slot it must not reuse).
        for sid in ch['fixed_slots']+ch['inflight_slots']:
            pos=by_id[sid]['position']
            if sid in free or any(s['id'] in free and s['position']<=pos for s in slots):
                violations.append({'change':ch['id'],'slot':sid,'rule':'fixed_or_inflight_slot_taken','detail':'earliest-free matching overran a locked predecessor slot'})
        for step_id in ch['pending_preds']:
            pick=next((s for s in slots if s['id'] in free and _eligible(s,ch['groups'])),None)
            if not pick:
                violations.append({'change':ch['id'],'rule':'no_slot_left'}); abort=True; break
            free.discard(pick['id']); used.append([pick['id'],'predecessor',step_id])
        if abort:
            assignments.append({'change':ch['id'],'allocation':used}); continue
        succ=next((s for s in slots if s['id'] in free and _eligible(s,ch['groups'])),None)
        if not succ:
            violations.append({'change':ch['id'],'rule':'no_successor_slot'})
            assignments.append({'change':ch['id'],'allocation':used}); continue
        free.discard(succ['id']); used.append([succ['id'],'successor',ch['successor']])
        if ch['needs_rollback']:
            backup=next((s for s in slots if s['id'] in free and _eligible(s,ch['groups'])),None)
            if not backup:
                violations.append({'change':ch['id'],'rule':'no_rollback_backup_slot'})
            else:
                free.discard(backup['id']); used.append([backup['id'],'backup',None])
                if backup['fault_group']==succ['fault_group']:
                    violations.append({'change':ch['id'],'succ_slot':succ['id'],'backup_slot':backup['id'],'rule':'backup_same_fault_group','detail':'earliest-free matching put the rollback slot in the successor fault group'})
        pred_pos=sorted(by_id[sid]['position'] for sid,role,_ in used if role=='predecessor')
        if len(pred_pos)>=2 and pred_pos!=list(range(min(pred_pos),max(pred_pos)+1)):
            violations.append({'change':ch['id'],'rule':'predecessor_segment_not_contiguous'})
        assignments.append({'change':ch['id'],'allocation':used})
    return {'assignments':assignments,'violations':violations}

# ---------------------------------------------------------------------------
# Relational loading and command handling
# ---------------------------------------------------------------------------

def _load(db, window_id):
    win=one(db,'SELECT * FROM maintenance_windows WHERE id=?',(window_id,))
    if not win:return None
    slots=many(db,'SELECT * FROM maintenance_slots WHERE window_id=? ORDER BY position',(window_id,))
    raw_changes=many(db,'SELECT * FROM change_requests WHERE window_id=? ORDER BY id',(window_id,))
    committed=many(db,"SELECT * FROM maintenance_commitments WHERE window_id=? AND state='committed'",(window_id,))
    # Occupancy outlives the commitment: an allocation whose step is dispatched
    # or confirmed stays locked even after a term switch releases the commitment.
    locked_slot={r['action_step_id']:r['slot_id']
                 for r in many(db,'SELECT * FROM commitment_allocations WHERE action_step_id IS NOT NULL')}
    signed_change_ids=set(); signed=[]
    for com in committed:
        rows=many(db,'SELECT * FROM commitment_allocations WHERE commitment_id=?',(com['id'],))
        ch_ids=[r['change_id'] for r in many(db,'SELECT change_id FROM commitment_changes WHERE commitment_id=? ORDER BY change_id',(com['id'],))]
        signed_change_ids.update(ch_ids)
        for r in rows:
            if r['action_step_id']:locked_slot[r['action_step_id']]=r['slot_id']
        signed.append({'commitment':com['id'],'term':com['term'],'authorization':com['authorization'],'changes':ch_ids,'allocations':rows})
    free_ids={s['id'] for s in slots if s['state']=='free'}
    changes=[]
    for cr in raw_changes:
        groups=json.loads(cr['eligible_groups']) if cr['eligible_groups'] else None
        steps=many(db,'SELECT * FROM change_steps WHERE change_id=? ORDER BY seq',(cr['id'],))
        fixed_slots=[]; inflight_slots=[]; pending=[]; successor=None; blocked=None; locked_step_by_slot={}
        for st in steps:
            row=one(db,'SELECT * FROM action_steps WHERE id=?',(st['action_step_id'],))
            if st['role']=='successor':successor=st['action_step_id']
            if row['state']=='failed':blocked='failed'
            if st['role']=='predecessor':
                sid=locked_slot.get(st['action_step_id'])
                if row['state']=='confirmed' and sid:
                    fixed_slots.append(sid); locked_step_by_slot[sid]=st['action_step_id']
                elif row['state']=='dispatched' and sid:
                    inflight_slots.append(sid); locked_step_by_slot[sid]=st['action_step_id']
                elif row['state']=='planned':
                    pending.append(st['action_step_id'])
        changes.append({'id':cr['id'],'priority':cr['priority'],'needs_rollback':bool(cr['needs_rollback']),
                        'groups':set(groups) if groups else None,'state':cr['state'],
                        'fixed_slots':fixed_slots,'inflight_slots':inflight_slots,'pending_preds':pending,
                        'successor':successor,'blocked':blocked,'locked_step_by_slot':locked_step_by_slot})
    return {'window':win,'slots':slots,'changes':changes,'free_ids':free_ids,
            'signed':signed,'signed_change_ids':signed_change_ids,
            'priority_levels':sorted({c['priority'] for c in changes},reverse=True)}

def release_term(db, domain_id, new_term):
    """Old-term commitments that never got used lose dispatch eligibility.

    Held slots return to the pool; slots with a dispatched but unresolved step
    stay occupied until takeover has a verifiable terminal receipt.
    """
    for w in many(db,'SELECT id FROM maintenance_windows WHERE domain_id=?',(domain_id,)):
        for com in many(db,"SELECT * FROM maintenance_commitments WHERE window_id=? AND state='committed' AND term<?",(w['id'],new_term)):
            db.execute("UPDATE maintenance_commitments SET state='released' WHERE id=?",(com['id'],))
            for a in many(db,'SELECT * FROM commitment_allocations WHERE commitment_id=?',(com['id'],)):
                slot=one(db,'SELECT * FROM maintenance_slots WHERE id=?',(a['slot_id'],))
                if slot and slot['state']=='held':
                    db.execute("UPDATE maintenance_slots SET state='free' WHERE id=?",(a['slot_id'],))
            for row in many(db,'SELECT change_id FROM commitment_changes WHERE commitment_id=?',(com['id'],)):
                cid=row['change_id']
                succ=one(db,"SELECT act.state FROM change_steps cs JOIN action_steps act ON act.id=cs.action_step_id WHERE cs.change_id=? AND cs.role='successor'",(cid,))
                # unfinished old-term work loses eligibility; only completed
                # changes keep their record, everything else awaits a fresh request.
                db.execute("UPDATE change_requests SET state=? WHERE id=?",
                           ('completed' if succ and succ['state'] in ('confirmed','failed') else 'superseded',cid))

def handle(db,x):
    op=x['op']
    if op=='open':
        if one(db,'SELECT 1 FROM maintenance_windows WHERE id=?',(x['id'],)):return {'decision':'window_exists'}
        domain=one(db,'SELECT * FROM domains WHERE id=?',(x['domain'],))
        if not domain or not x.get('slots') or x['end']<=x['start']:return {'decision':'window_denied'}
        positions=[s['position'] for s in x['slots']]
        if len(set(positions))!=len(positions) or any(not s.get('fault_group') for s in x['slots']):
            return {'decision':'window_denied'}
        db.execute('INSERT INTO maintenance_windows VALUES(?,?,?,?,?)',(x['id'],x['domain'],x['start'],x['end'],'open'))
        db.executemany('INSERT INTO maintenance_slots VALUES(?,?,?,?,?)',[(s['id'],x['id'],s['position'],s['fault_group'],'free') for s in sorted(x['slots'],key=lambda s:s['position'])])
        return {'decision':'window_opened','slots':len(x['slots'])}
    if op=='slot_add':
        win=one(db,'SELECT * FROM maintenance_windows WHERE id=?',(x['window'],))
        if not win or one(db,'SELECT 1 FROM maintenance_slots WHERE id=?',(x['id'],)) or one(db,'SELECT 1 FROM maintenance_slots WHERE window_id=? AND position=?',(x['window'],x['position'])):
            return {'decision':'slot_denied'}
        db.execute('INSERT INTO maintenance_slots VALUES(?,?,?,?,?)',(x['id'],x['window'],x['position'],x['fault_group'],'free'))
        return {'decision':'slot_added'}
    if op=='mark_fixed':
        # Synthetic local input: an already-confirmed predecessor whose slot is a
        # locked fixed point for the window (e.g. a change completed before signoff).
        slot=one(db,'SELECT * FROM maintenance_slots WHERE id=?',(x['slot'],))
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(x['step'],))
        if not slot or not step or step['state']!='confirmed' or one(db,'SELECT 1 FROM commitment_allocations WHERE action_step_id=?',(x['step'],)):
            return {'decision':'mark_fixed_denied'}
        anchor='anchor:'+x['slot']
        if not one(db,'SELECT 1 FROM maintenance_commitments WHERE id=?',(anchor,)):
            db.execute('INSERT INTO maintenance_commitments VALUES(?,?,?,?,?)',(anchor,slot['window_id'],0,'fixed','terminal'))
        db.execute('INSERT INTO commitment_allocations VALUES(?,?,?,?,?,?)',(anchor+':'+x['step'],anchor,x['change'],x['slot'],'predecessor',x['step']))
        db.execute("UPDATE maintenance_slots SET state='used' WHERE id=? AND state IN ('free','held')",(x['slot'],))
        return {'decision':'fixed_marked','slot':x['slot'],'step':x['step']}
    if op=='change_add':
        win=one(db,'SELECT * FROM maintenance_windows WHERE id=?',(x['window'],))
        if not win or one(db,'SELECT 1 FROM change_requests WHERE id=?',(x['id'],)):return {'decision':'change_denied'}
        steps=x['steps']
        if not steps or [s['seq'] for s in steps]!=list(range(len(steps))) or sum(1 for s in steps if s['role']=='successor')!=1 or steps[-1]['role']!='successor':
            return {'decision':'change_denied'}
        for s in steps:
            row=one(db,'SELECT * FROM action_steps WHERE id=?',(s['action_step'],))
            p=one(db,'SELECT * FROM action_plans WHERE id=?',(row['plan_id'],)) if row else None
            if not row or not p or p['domain_id']!=win['domain_id']:return {'decision':'change_denied'}
        db.execute('INSERT INTO change_requests VALUES(?,?,?,?,?,?,?)',(x['id'],x['window'],x.get('service','svc'),x['priority'],1 if x.get('needs_rollback') else 0,json.dumps(x.get('eligible_groups') or [],sort_keys=True),'pending'))
        db.executemany('INSERT INTO change_steps VALUES(?,?,?,?,?)',[(s.get('id',f"{x['id']}-cs-{s['seq']}"),x['id'],s['seq'],s['action_step'],s['role']) for s in steps])
        return {'decision':'change_recorded'}
    if op=='authorize':
        loaded=_load(db,x['window'])
        if not loaded:return {'decision':'authorize_denied'}
        if x['mode'] not in ('drain','reserve'):return {'decision':'authorize_denied'}
        term=current(db,loaded['window']['domain_id'],x['at'])
        if not term or term['holder']!=x['holder'] or term['term']!=x['term']:return {'decision':'fenced_authorization'}
        reserve=x.get('reserve_group') if x['mode']=='reserve' else None
        if x['mode']=='reserve' and not reserve:return {'decision':'authorize_denied'}
        pending=[c for c in loaded['changes'] if c['id'] not in loaded['signed_change_ids'] and c['state']=='pending']
        best=solve(pending,loaded['slots'],loaded['free_ids'],loaded['priority_levels'],reserve)
        chosen={cid:alloc for cid,alloc in (best['picked'] if best else [])}
        com_id=x['commitment']
        if one(db,'SELECT 1 FROM maintenance_commitments WHERE id=?',(com_id,)):return {'decision':'commitment_exists'}
        db.execute('INSERT INTO maintenance_commitments VALUES(?,?,?,?,?)',(com_id,x['window'],term['term'],x['mode'],'committed' if chosen else 'empty'))
        for cid,alloc in chosen.items():
            db.execute('INSERT INTO commitment_changes VALUES(?,?)',(com_id,cid))
            db.execute("UPDATE change_requests SET state='committed' WHERE id=?",(cid,))
            for sid,role,step_id in alloc:
                db.execute('INSERT INTO commitment_allocations VALUES(?,?,?,?,?,?)',(f"{com_id}:{cid}:{role}:{sid}",com_id,cid,sid,role,step_id))
                if role!='backup':
                    db.execute("UPDATE maintenance_slots SET state='held' WHERE id=? AND state='free'",(sid,))
        unsigned=[]
        for c in loaded['changes']:
            if c['id'] in loaded['signed_change_ids'] or c['id'] in chosen or c['state']=='completed':
                continue
            if c['state']=='superseded':
                unsigned.append({'change':c['id'],'constraint':'commitment_released_by_term_change'})
            elif c['state']=='pending':
                unsigned.append({'change':c['id'],'constraint':unsigned_reason(c,loaded['slots'],best['free'] if best else loaded['free_ids'],reserve)})
        return {'decision':'committed' if chosen else 'nothing_signable','commitment':com_id,'term':term['term'],
                'signed':[{'change':cid,'allocation':[{'slot':sid,'role':role,'action_step':step_id} for sid,role,step in alloc]} for cid,alloc in sorted(chosen.items())],
                'unsigned':unsigned,'reserve_group':reserve}
    if op=='naive_greedy':
        loaded=_load(db,x['window'])
        if not loaded:return {'decision':'unknown_window'}
        pending=[c for c in loaded['changes'] if c['id'] not in loaded['signed_change_ids'] and c['state']=='pending']
        return {'decision':'naive_preview','preview':naive_greedy(pending,loaded['slots'],loaded['free_ids'])}
    if op=='snapshot':
        loaded=_load(db,x['window'])
        if not loaded:return {'decision':'unknown_window'}
        coms=many(db,'SELECT id,term,authorization,state FROM maintenance_commitments WHERE window_id=? ORDER BY id',(x['window'],))
        return {'decision':'snapshot','window':loaded['window']['id'],
                'slots':[{'id':s['id'],'position':s['position'],'fault_group':s['fault_group'],'state':s['state']} for s in loaded['slots']],
                'changes':[{'id':c['id'],'priority':c['priority'],'state':c['state'],'needs_rollback':c['needs_rollback']} for c in loaded['changes']],
                'commitments':[{'id':cm['id'],'term':cm['term'],'authorization':cm['authorization'],'state':cm['state'],
                                'changes':[r['change_id'] for r in many(db,'SELECT change_id FROM commitment_changes WHERE commitment_id=? ORDER BY change_id',(cm['id'],))]} for cm in coms]}
    return {'decision':'unknown_operation'}
def run(db,x):return act(db,'window',x,handle)
