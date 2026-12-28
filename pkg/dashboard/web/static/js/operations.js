(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const el = (tag, text, cls) => {
    const item = document.createElement(tag);
    if (text != null) item.textContent = text;
    if (cls) item.className = cls;
    return item;
  };
  const pretty = obj => JSON.stringify(obj, null, 2);
  const path = encodeURIComponent;
  const steps = [];
  const cards = [...document.querySelectorAll('[data-path]')];
  const snapshots = new Map();
  const labels = {
    waiting: '等待依赖', queued: '已排队', running: '运行中', dead: '死信',
    failed: '失败', completed: '完成', approval: '待审批', skipped: '已跳过'
  };
  function report(message, error = false) {
    $('notice').textContent = message;
    $('notice').className = error ? 'error' : '';
    if (error) $('notice').scrollIntoView({ block: 'nearest' });
  }
  async function api(route, body) {
    const opts = { cache: 'no-store', signal: AbortSignal.timeout(15000) };
    if (body !== undefined) {
      opts.method = 'POST';
      opts.body = JSON.stringify(body);
      opts.headers = { 'Content-Type': 'application/json' };
    }
    const response = await fetch('/api/v5/' + route, opts);
    if (!response.ok) {
      const messages = { 401: '请重新登录', 404: '功能未启用或资源不存在', 409: '状态已变化或 ID 冲突，请刷新后核对' };
      throw new Error(messages[response.status] || (await response.text()).slice(0, 180) || '请求失败');
    }
    return response.json();
  }
  async function busy(button, task) {
    if (button.disabled) return;
    button.disabled = true;
    try { await task(); } catch (err) { report(err.message, true); }
    finally { button.disabled = false; }
  }
  function action(text, task) {
    const button = el('button', text);
    button.type = 'button';
    button.onclick = () => busy(button, task);
    return button;
  }
  function summarize(route, data) {
    switch (route) {
      case 'a2a/scheduler': return data.waiting + ' 个等待请求';
      case 'workflows': return data.length + ' 个实例';
      case 'a2a/dead-letters': return data.length + ' 条待处理';
      case 'edge': return Object.values(data).filter(link => link.retrying).length + ' / ' + Object.keys(data).length + ' 重试';
      case 'streams': return Object.keys(data.windows).length + ' 个窗口';
    }
  }
  let selected = null;
  function details(card) {
    selected = card;
    cards.forEach(other => other.classList.toggle('selected', other === card));
    $('detail').hidden = !card;
    if (!card) return;
    const route = card.dataset.path;
    const snap = snapshots.get(route);
    const list = $('records');
    list.replaceChildren();
    $('detailTitle').textContent = card.firstChild.textContent;
    if (!snap || snap.error) {
      list.textContent = snap ? snap.error : '读取中';
      return;
    }
    if (route === 'a2a/dead-letters' || route === 'workflows') {
      if (!snap.data.length) list.textContent = '暂无记录';
      for (const item of snap.data) {
        const row = el('div', null, 'record row');
        if (route === 'workflows') {
          row.append(el('b', item), action('查看工作流', async () => {
            $('runs').value = item;
            await openRun();
            $('runView').scrollIntoView({ block: 'nearest' });
          }));
        } else {
          row.append(el('span', item.id + ' · ' + (item.reason || '已达重试上限')),
            action('重投', async () => {
              if (!confirm('重投 ' + item.id + '？任务可能再次产生外部效果，已结束的工作流不会重启。')) return;
              await api(route + '/' + path(item.id) + '/redrive', { epoch: item.epoch });
              await refresh();
              report(item.id + ' 已重新入队');
            }));
        }
        list.append(row);
      }
    } else {
      list.append(el('pre', pretty(snap.data)));
    }
  }
  let refreshID = 0;
  async function refresh() {
    const token = ++refreshID;
    await Promise.all(cards.map(async card => {
      const route = card.dataset.path;
      const label = card.querySelector('strong');
      try {
        const data = (await api(route)) ?? [];
        if (token !== refreshID) return;
        snapshots.set(route, { data });
        label.textContent = summarize(route, data);
        label.className = '';
        if (route === 'workflows') {
          const current = $('runs').value;
          $('runs').replaceChildren(new Option('新建草稿', ''));
          for (const id of data) $('runs').add(new Option(id, id));
          $('runs').value = data.includes(current) ? current : '';
        }
      } catch (err) {
        if (token !== refreshID) return;
        snapshots.set(route, { error: err.message });
        label.textContent = err.message.includes('未启用') ? '未启用' : '读取失败';
        label.className = 'off';
      }
    }));
    if (token !== refreshID) return;
    details(selected);
    if ($('runs').value) await openRun();
  }

  // Rank by the longest dependency path, independent of step declaration order.
  function graph(target, nodes, run) {
    target.replaceChildren();
    if (!nodes.length) {
      target.textContent = '添加第一个步骤，或载入诊断示例查看并行任务如何汇合。';
      return;
    }
    const byID = new Map(nodes.map(step => [step.id, step]));
    const ranks = new Map();
    function rank(id) {
      if (!ranks.has(id)) ranks.set(id, 1 + Math.max(-1, ...(byID.get(id).needs || []).map(rank)));
      return ranks.get(id);
    }
    const canvas = el('div', null, 'graph');
    const levels = Array.from({ length: 1 + Math.max(...nodes.map(s => rank(s.id))) }, () => el('div', null, 'level'));
    const tiles = new Map();
    canvas.append(...levels);
    target.append(canvas);
    for (const step of nodes) {
      const tile = el('div', null, 'node');
      const status = run ? run.nodes[step.id] : '';
      tile.dataset.state = status;
      tile.append(el('b', step.id), el('div', step.skill + ' · ' + (step.placement || 'auto')));
      if (step.when) tile.append(el('div', step.when));
      if (step.needs?.length) tile.append(el('div', '依赖 ' + step.needs.join(', ')));
      if (step.approval) tile.append(el('div', '人工审批'));
      if (step.onFailure) tile.append(el('div', '失败补偿'));
      if (!run) {
        tile.append(action('删除', () => {
          if (steps.some(s => s.needs?.includes(step.id))) throw new Error('请先删除依赖该步骤的下游节点');
          steps.splice(steps.indexOf(step), 1);
          drawDraft();
        }));
      } else {
        tile.append(el('b', labels[status] || status));
        if (status === 'approval') tile.append(action('批准执行', async () => {
          if (!confirm('确认批准 ' + run.id + ' 中的 ' + step.id + '？')) return;
          await api('workflows/' + path(run.id) + '/approve/' + path(step.id), {});
          await openRun();
          report(step.id + ' 已批准');
        }));
      }
      levels[rank(step.id)].append(tile);
      tiles.set(step.id, tile);
    }
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('aria-hidden', 'true');
    canvas.prepend(svg);
    const bounds = canvas.getBoundingClientRect();
    for (const step of nodes) {
      for (const parent of step.needs || []) {
        const a = tiles.get(parent).getBoundingClientRect();
        const b = tiles.get(step.id).getBoundingClientRect();
        const x = a.right - bounds.left, y = a.top + a.height / 2 - bounds.top;
        const u = b.left - bounds.left, v = b.top + b.height / 2 - bounds.top;
        const edge = document.createElementNS(svg.namespaceURI, 'path');
        edge.setAttribute('d', 'M' + x + ' ' + y + ' H' + (x + 27) + ' V' + v + ' H' + u + ' l-6 -4 m0 8 l6 -4');
        edge.setAttribute('stroke', '#5088ba');
        edge.setAttribute('fill', 'none');
        edge.setAttribute('stroke-width', '1.6');
        svg.append(edge);
      }
    }
  }
  function drawDraft() {
    $('dependencies').replaceChildren();
    for (const step of steps) {
      const choice = el('input');
      choice.type = 'checkbox';
      choice.value = step.id;
      const label = el('label');
      label.append(choice, step.id);
      $('dependencies').append(label);
    }
    graph($('preview'), steps);
  }
  let runRequest = 0;
  async function openRun() {
    const id = $('runs').value;
    const token = ++runRequest;
    $('draft').hidden = Boolean(id);
    $('runView').hidden = !id;
    if (!id) { drawDraft(); return; }
    $('runSummary').textContent = '读取中';
    $('runJson').textContent = '';
    $('liveGraph').replaceChildren();
    try {
      const run = await api('workflows/' + path(id));
      if (token !== runRequest || id !== $('runs').value) return;
      $('runSummary').textContent = id + ' · ' + (labels[run.state] || run.state);
      $('runJson').textContent = pretty(run);
      graph($('liveGraph'), run.steps, run);
    } catch (err) {
      if (token === runRequest) $('runSummary').textContent = err.message;
    }
  }

  cards.forEach(card => { card.onclick = () => details(card); });
  $('close').onclick = () => details(null);
  $('refresh').onclick = () => busy($('refresh'), refresh);
  $('reload').onclick = () => busy($('reload'), openRun);
  $('runs').onchange = openRun;
  $('example').onclick = () => {
    if (steps.length && !confirm('替换当前草稿中的步骤？')) return;
    steps.splice(0, steps.length,
      { id: 'logs', skill: 'logs', placement: 'prefer-edge' },
      { id: 'image', skill: 'vision' },
      { id: 'diagnosis', skill: 'diag', needs: ['logs', 'image'] },
      { id: 'review', skill: 'review', needs: ['diagnosis'], approval: true });
    drawDraft();
  };
  $('addStep').onsubmit = event => {
    event.preventDefault();
    const id = $('step').value, skill = $('skill').value.trim();
    const needs = [...$('dependencies').querySelectorAll(':checked')].map(input => input.value);
    if (!skill || steps.length >= 64 || steps.some(s => s.id === id)) return report('技能不能为空，步骤 ID 需唯一，最多 64 步。', true);
    if ($('failure').checked && !needs.length) return report('失败补偿需要至少一个前置步骤。', true);
    steps.push({ id, skill, needs, placement: $('placement').value, when: $('condition').value.trim(),
      approval: $('approval').checked, onFailure: $('failure').checked });
    $('addStep').reset();
    drawDraft();
    report('已添加 ' + id + '。草稿仅保存在当前页面。');
  };
  $('submitFlow').onsubmit = event => {
    event.preventDefault();
    busy(event.submitter || document.querySelector('.primary'), async () => {
      if (!steps.length) throw new Error('请先添加步骤');
      const id = $('run').value, org = $('org').value.trim(), unit = $('unit').value.trim();
      if (!org || !unit) throw new Error('请填写组织和单元');
      const input = JSON.parse($('payload').value);
      if (!confirm('将 ' + steps.length + ' 个步骤提交给 ' + org + '/' + unit + '，运行 ID 为 ' + id + '？')) return;
      await api('workflows', { id, org, unit, input, steps });
      report('已提交 ' + id);
      await refresh();
      if (![...$('runs').options].some(o => o.value === id)) $('runs').add(new Option(id, id));
      $('runs').value = id;
      await openRun();
    });
  };
  $('lookup').onsubmit = event => {
    event.preventDefault();
    busy($('lookup').querySelector('button'), async () => {
      const target = $('result');
      target.hidden = false;
      target.textContent = '读取中';
      try { target.textContent = pretty(await api($('kind').value + '/' + path($('key').value))); }
      catch (err) { target.textContent = err.message; }
    });
  };
  drawDraft();
  refresh();
})();
