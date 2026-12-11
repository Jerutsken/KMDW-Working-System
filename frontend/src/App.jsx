import { useEffect, useRef, useState } from 'react';
import {
  LayoutDashboard, Database, UploadCloud, Layers3, Activity,
  Settings, Search, Bell, ChevronDown, FileText, FileJson,
  FileSpreadsheet, CheckCircle2, Clock3, ArrowUpRight, CloudUpload,
  CircleHelp, MoreHorizontal
} from 'lucide-react';
import './App.css';
const API = (import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/$/, '');

const initialActivity = [];

function App() {
  const inputRef = useRef(null);
  const [files, setFiles] = useState([]);
  const [activity, setActivity] = useState(initialActivity);
  const [dragging, setDragging] = useState(false);
  const [search, setSearch] = useState('');
  const [notice, setNotice] = useState('');
  const [backend, setBackend] = useState('Connecting');
  const [totalUploads, setTotalUploads] = useState(0);
  const [warehouse, setWarehouse] = useState(null);
  const [warehouseError, setWarehouseError] = useState('');
  const [warehouseLoading, setWarehouseLoading] = useState(true);
  const [pipelineRuns, setPipelineRuns] = useState([]);
  const [pipelineError, setPipelineError] = useState('');
  const [pipelineLoading, setPipelineLoading] = useState(true);
  const [pipelineRunning, setPipelineRunning] = useState(false);
  const [pipelineActionMessage, setPipelineActionMessage] = useState('');
  const [pipelineActionError, setPipelineActionError] = useState('');
  const [authToken, setAuthToken] = useState(localStorage.getItem('kmdw_access_token') || '');
  const [email,setEmail]=useState(''); const [password,setPassword]=useState(''); const [authNotice,setAuthNotice]=useState('');

  const headers = authToken ? { Authorization: `Bearer ${authToken}` } : {};
  const refreshActivity = async (token=authToken) => { try { const r=await fetch(`${API}/api/v1/files`,{headers:token ? {Authorization:`Bearer ${token}`} : {}}); if(!r.ok) throw new Error(); const data=await r.json(); setTotalUploads(data.staged ?? data.total ?? 0); setActivity(data.items.map(x=>({name:x.original_name,type:x.extension.replace('.','').toUpperCase(),size:formatSize(x.size_bytes),stage:'Stage',status:x.status,detail:x.status_detail,time:new Date(x.created_at).toLocaleString()}))); } catch { setBackend('Offline / auth required'); } };
  const refreshWarehouse = async (token=authToken) => {
    setWarehouseLoading(true);
    try {
      const response = await fetch(`${API}/api/v1/warehouse/summary`, {
        headers: token ? { Authorization: `Bearer ${token}` } : {}
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        throw new Error(data.detail || `Warehouse request failed (${response.status})`);
      }
      setWarehouse(data);
      setWarehouseError('');
    } catch (error) {
      setWarehouse(null);
      setWarehouseError(error instanceof Error ? error.message : 'Warehouse data is unavailable.');
    } finally {
      setWarehouseLoading(false);
    }
  };
  const refreshPipelineRuns = async (token=authToken) => {
    setPipelineLoading(true);
    try {
      const response = await fetch(`${API}/api/v1/pipeline/runs?limit=10`, {
        headers: token ? { Authorization: `Bearer ${token}` } : {}
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        const detail = typeof data.detail === 'string' ? data.detail : '';
        throw new Error(response.status === 401 && !token
          ? 'Sign in to view pipeline run history.'
          : detail || `Pipeline history request failed (${response.status})`);
      }
      setPipelineRuns(data.items || []);
      setPipelineError('');
    } catch (error) {
      setPipelineRuns([]);
      setPipelineError(error instanceof Error ? error.message : 'Pipeline history is unavailable.');
    } finally {
      setPipelineLoading(false);
    }
  };
  useEffect(()=>{
    fetch(`${API}/health`)
      .then(r=>{if(!r.ok) throw new Error('API health check failed'); return r.json();})
      .then(data=>setBackend(data.warehouse_readonly_configured ? 'API online · reporting configured' : 'API online · report setup needed'))
      .catch(()=>setBackend('Offline'));
    refreshActivity();
    refreshWarehouse();
    refreshPipelineRuns();
  }, []);
  const signIn=async(e)=>{e.preventDefault();setAuthNotice('Signing in…');try{const url=(import.meta.env.VITE_SUPABASE_URL||'').replace(/\/$/,'');const key=import.meta.env.VITE_SUPABASE_ANON_KEY||'';if(!url||!key)throw new Error('Set VITE_SUPABASE_URL and VITE_SUPABASE_ANON_KEY in frontend build environment');const r=await fetch(`${url}/auth/v1/token?grant_type=password`,{method:'POST',headers:{apikey:key,'Content-Type':'application/json'},body:JSON.stringify({email,password})});const d=await r.json();if(!r.ok)throw new Error(d.msg||d.message||'Invalid credentials');localStorage.setItem('kmdw_access_token',d.access_token);setAuthToken(d.access_token);setPassword('');setAuthNotice('Supabase session connected.');await Promise.all([refreshActivity(d.access_token),refreshWarehouse(d.access_token),refreshPipelineRuns(d.access_token)]);}catch(err){setAuthNotice(err.message);}};
  const signOut=()=>{localStorage.removeItem('kmdw_access_token');setAuthToken('');setAuthNotice('Signed out.');refreshActivity('');refreshWarehouse('');refreshPipelineRuns('');};

  const addFiles = async (list) => {
    const accepted = Array.from(list || []).filter((f) => /\.(csv|json|txt)$/i.test(f.name));
    if (!accepted.length) { setNotice('Please choose CSV, JSON, or TXT files.'); return; }
    let successes=0; const failures=[];
    for (const file of accepted) {
      const form=new FormData(); form.append('file',file);
      try { const response=await fetch(`${API}/api/v1/files`,{method:'POST',headers,body:form}); const data=await response.json(); if(!response.ok) throw new Error(data.detail || 'Upload failed'); successes++; }
      catch(e) { failures.push(`${file.name}: ${e.message}`); }
    }
    setNotice(`${successes} file(s) uploaded to backend staging.${failures.length ? ' Errors: '+failures.join('; ') : ''}`);
    await refreshActivity(); setFiles([]);
  };

  const runPipeline = async () => {
    setPipelineRunning(true);
    setPipelineActionMessage('');
    setPipelineActionError('');
    try {
      const response = await fetch(`${API}/api/v1/pipeline/run`, {
        method: 'POST',
        headers
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        const detail = typeof data.detail === 'string'
          ? data.detail
          : data.detail?.message;
        throw new Error(detail || `Pipeline request failed (${response.status})`);
      }

      const imported = data.ingestion?.imported || [];
      const warnings = data.ingestion?.warnings || [];
      const importedRows = imported.reduce((total, file) => total + Number(file.rows || 0), 0);
      const removedDuplicates = imported.reduce(
        (total, file) => total + Number(file.duplicates_removed || 0),
        0
      );
      const outcome = imported.length
        ? `Processed ${importedRows} input row(s) from ${imported.length} staged CSV(s); removed ${removedDuplicates} exact duplicate row(s).`
        : 'No supported staged CSVs; rebuilt from current source tables.';
      setPipelineActionMessage(
        `Pipeline run #${data.run_id} succeeded. ${outcome}${warnings.length ? ` ${warnings.join(' ')}` : ''}`
      );
      await Promise.all([refreshPipelineRuns(), refreshWarehouse(), refreshActivity()]);
    } catch (error) {
      setPipelineActionError(
        error instanceof Error ? error.message : 'Pipeline run failed.'
      );
      await Promise.all([refreshPipelineRuns(), refreshActivity()]);
    } finally {
      setPipelineRunning(false);
    }
  };

  const formatSize = (bytes) => bytes < 1024 * 1024
    ? `${Math.max(1, Math.round(bytes / 1024))} KB`
    : `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  const formatNumber = (value) => new Intl.NumberFormat().format(Number(value));
  const formatCurrency = (value) => value == null
    ? '—'
    : new Intl.NumberFormat('en-PH', { style: 'currency', currency: 'PHP' }).format(Number(value));

  const filtered = activity.filter((item) => item.name.toLowerCase().includes(search.toLowerCase()));
  const fileIcon = (type) => type === 'JSON' ? <FileJson size={18}/> : type === 'TXT' ? <FileText size={18}/> : <FileSpreadsheet size={18}/>;

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark"><Layers3 size={21}/></div>
          <div><strong>KMDW</strong><span>DATA WAREHOUSE</span></div>
        </div>
        <div className="nav-label">WORKSPACE</div>
        <nav>
          <a className="nav-item active" href="#overview"><LayoutDashboard size={18}/> Overview</a>
          <a className="nav-item" href="#upload"><UploadCloud size={18}/> File ingestion</a>
          <a className="nav-item" href="#pipeline"><Database size={18}/> Data pipeline</a>
          <a className="nav-item" href="#activity"><Activity size={18}/> Activity logs</a>
        </nav>
        <div className="sidebar-bottom">
          <a className="nav-item" href="#settings"><Settings size={18}/> Settings</a>
          <a className="nav-item" href="#help"><CircleHelp size={18}/> Help & support</a>
          <div className="connection-card">
            <span className="connection-dot"></span>
            <div><b>Supabase</b><small>{backend}</small></div>
            <span className={`pending-pill ${warehouse ? 'connected-pill' : ''}`}>{warehouse ? 'Ready' : 'Pending'}</span>
          </div>
          <div className="profile">
            <div className="avatar">G5</div>
            <div><b>Group 5</b><small>Project workspace</small></div>
            <MoreHorizontal size={18} className="muted-icon"/>
          </div>
        </div>
      </aside>

      <main className="main-content" id="overview">
        <header className="topbar">
          <div className="breadcrumb">Workspace <span>/</span> <b>Overview</b></div>
          <div className="top-actions">
            {!authToken ? <form onSubmit={signIn} style={{display:'flex',gap:6,alignItems:'center'}}><input aria-label="Supabase email" value={email} onChange={e=>setEmail(e.target.value)} placeholder="Supabase email" style={{width:145}}/><input aria-label="Supabase password" type="password" value={password} onChange={e=>setPassword(e.target.value)} placeholder="Password" style={{width:110}}/><button type="submit">Sign in</button></form> : <button type="button" onClick={signOut}>Sign out</button>}
            {authNotice && <small>{authNotice}</small>}
            <label className="searchbox"><Search size={16}/><input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search files..." /></label>
            <button className="icon-button" aria-label="Notifications"><Bell size={18}/><i/></button>
            <div className="user-chip"><div className="avatar small">G5</div><span>Team workspace</span><ChevronDown size={15}/></div>
          </div>
        </header>

        <section className="page-heading">
          <div><p className="eyebrow">DATA OPERATIONS</p><h1>Good day, Group 5 <span>👋</span></h1><p className="subtitle">Monitor your warehouse and bring new data into your pipeline.</p></div>
          <button className="primary-button" onClick={() => inputRef.current?.click()}><UploadCloud size={17}/> Upload files</button>
        </section>

        <section className="stats-grid">
          <article className="stat-card"><div className="stat-top"><span>Source datasets</span><span className="stat-icon purple"><Database size={18}/></span></div><strong>{warehouse ? formatNumber(warehouse.source_datasets) : '—'}</strong><small>Bronze source tables</small></article>
          <article className="stat-card"><div className="stat-top"><span>Files staged</span><span className="stat-icon orange"><FileText size={18}/></span></div><strong>{formatNumber(totalUploads)}</strong><small>Files staged through backend API</small></article>
          <article className="stat-card"><div className="stat-top"><span>Sales transactions</span><span className="stat-icon blue"><Database size={18}/></span></div><strong>{warehouse ? formatNumber(warehouse.sales.transactions) : '—'}</strong><small>Agency + corporate sales</small></article>
          <article className="stat-card"><div className="stat-top"><span>Ticket revenue</span><span className="stat-icon green"><Activity size={18}/></span></div><strong>{warehouse ? formatCurrency(warehouse.sales.ticket_revenue) : '—'}</strong><small>Total incl. taxes/fees: {warehouse ? formatCurrency(warehouse.sales.total_amount) : '—'}</small></article>
        </section>

        <section className="content-grid">
          <article className="panel upload-panel" id="upload">
            <div className="panel-heading"><div><h2>Upload data files</h2><p>Import files to begin your data workflow.</p></div><span className="heading-icon"><CloudUpload size={19}/></span></div>
            <div className={`dropzone ${dragging ? 'dragging' : ''}`} onDragOver={e => {e.preventDefault();setDragging(true)}} onDragLeave={() => setDragging(false)} onDrop={e => {e.preventDefault();setDragging(false);addFiles(e.dataTransfer.files)}} onClick={() => inputRef.current?.click()} role="button" tabIndex="0" onKeyDown={e => e.key === 'Enter' && inputRef.current?.click()}>
              <div className="upload-symbol"><UploadCloud size={25}/></div>
              <h3>Drag and drop files here</h3><p>or <span>browse from your computer</span></p>
              <div className="file-types"><span><FileSpreadsheet size={15}/> CSV</span><span><FileJson size={15}/> JSON</span><span><FileText size={15}/> TXT</span></div>
              <small>Supported formats · Maximum size depends on backend configuration</small>
            </div>
            <input ref={inputRef} type="file" accept=".csv,.json,.txt" multiple hidden onChange={e => addFiles(e.target.files)}/>
            {notice && <div className="notice">{notice}</div>}
            {files.length > 0 && <div className="selected-files"><b>Selected in this session</b>{files.map((f,i)=><div key={`${f.name}-${i}`} className="selected-file">{fileIcon(f.name.split('.').pop().toUpperCase())}<span>{f.name}</span><small>{formatSize(f.size)}</small><CheckCircle2 size={16} className="positive-icon"/></div>)}</div>}
          </article>

          <article className="panel pipeline-panel" id="pipeline">
            <div className="panel-heading"><div><h2>Data pipeline</h2><p>Append staged CSVs, deduplicate, then rebuild Silver and Gold.</p></div><button className="primary-button pipeline-run-button" type="button" onClick={runPipeline} disabled={pipelineRunning}>{pipelineRunning ? 'Running…' : 'Run pipeline'} <Activity size={15}/></button></div>
            <div className="pipeline">
              <div className="pipeline-step"><div className="stage-icon stage-gray"><UploadCloud size={19}/></div><div><b>Stage</b><small>File landing area</small></div><span className="stage-tag">Input</span></div>
              <div className="pipeline-connector"></div>
              <div className="pipeline-step"><div className="stage-icon stage-orange"><Database size={19}/></div><div><b>Bronze</b><small>Raw ingested data</small></div><span className="stage-tag">Raw</span></div>
              <div className="pipeline-connector"></div>
              <div className="pipeline-step"><div className="stage-icon stage-blue"><Layers3 size={19}/></div><div><b>Silver</b><small>Cleaned and transformed</small></div><span className="stage-tag">Clean</span></div>
              <div className="pipeline-connector"></div>
              <div className="pipeline-step"><div className="stage-icon stage-green"><CheckCircle2 size={19}/></div><div><b>Gold</b><small>Analytics-ready data</small></div><span className="stage-tag">Curated</span></div>
            </div>
            <div className="pipeline-note"><Activity size={16}/><span>Supported CSVs append to source tables; exact duplicates are removed before Silver/Gold rebuild. Live Kafka runs separately.</span></div>
            {pipelineActionMessage && <div className="notice" role="status">{pipelineActionMessage}</div>}
            {pipelineActionError && <div className="notice pipeline-action-error" role="alert">{pipelineActionError}</div>}
          </article>
        </section>

        <section className="panel pipeline-history-panel" aria-label="Pipeline run history">
          <div className="panel-heading">
            <div><h2>Pipeline run history</h2><p>Durable status and per-module results from recent runs.</p></div>
            <button className="text-button" type="button" onClick={() => refreshPipelineRuns()}>Refresh <Activity size={15}/></button>
          </div>
          {pipelineLoading && <div className="empty-row">Loading pipeline run history…</div>}
          {!pipelineLoading && pipelineError && <div className="notice" role="alert">{pipelineError}</div>}
          {!pipelineLoading && !pipelineError && pipelineRuns.length === 0 && <div className="empty-row">No pipeline runs have been recorded.</div>}
          {!pipelineLoading && !pipelineError && pipelineRuns.length > 0 && (
            <div className="pipeline-runs">
              {pipelineRuns.map((run) => (
                <article className="pipeline-run" key={run.run_id}>
                  <div className="pipeline-run-top">
                    <div><b>Run #{run.run_id}</b><small>{new Date(run.started_at).toLocaleString()}</small></div>
                    <span className={`run-status ${run.status}`}>{run.status}</span>
                  </div>
                  <div className="pipeline-run-meta">
                    <span>{run.modules.length} module{run.modules.length !== 1 ? 's' : ''}</span>
                    {run.completed_at && <span>Finished {new Date(run.completed_at).toLocaleString()}</span>}
                  </div>
                  {run.error && <div className="pipeline-run-error">{run.error}</div>}
                  {run.modules.length > 0 && (
                    <details>
                      <summary>Module results</summary>
                      <ul className="module-results">
                        {run.modules.map((module) => (
                          <li key={module.module_name}>
                            <span>{module.module_name}</span>
                            <span className={`module-status ${module.status}`}>{module.status}</span>
                          </li>
                        ))}
                      </ul>
                    </details>
                  )}
                </article>
              ))}
            </div>
          )}
        </section>

        <section className="analytics-grid" aria-label="Warehouse summary">
          <article className="panel">
            <div className="panel-heading">
              <div><h2>Official revenue by flight status</h2><p>Same-day status matches only; unmatched sales are shown separately.</p></div>
              <span className="heading-icon"><Activity size={19}/></span>
            </div>
            {warehouseError && <div className="notice" role="alert">{warehouseError}</div>}
            {warehouseLoading && <div className="empty-row">Loading warehouse metrics…</div>}
            {!warehouseLoading && !warehouseError && warehouse?.revenue_by_status?.length > 0 && (
              <div className="table-wrap">
                <table>
                  <thead><tr><th>STATUS</th><th>SALES</th><th>TICKET REVENUE</th><th>SHARE</th></tr></thead>
                  <tbody>
                    {warehouse.revenue_by_status.map((row) => (
                      <tr key={row.status_name}>
                        <td>{row.status_name}</td>
                        <td>{formatNumber(row.sales)}</td>
                        <td>{formatCurrency(row.ticket_revenue)}</td>
                        <td>{Number(row.pct_of_ticket_revenue).toFixed(2)}%</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </article>
          <article className="panel">
            <div className="panel-heading">
              <div><h2>Flight and data quality</h2><p>Current warehouse facts and silver-layer audit totals.</p></div>
              <span className="heading-icon"><Layers3 size={19}/></span>
            </div>
            {warehouse && (
              <div className="warehouse-metrics">
                <div><span>Flight status events</span><strong>{formatNumber(warehouse.flight_status.events)}</strong></div>
                <div><span>Delayed · cancelled</span><strong>{formatNumber(warehouse.flight_status.delayed)} · {formatNumber(warehouse.flight_status.cancelled)}</strong></div>
                <div><span>Delay minutes</span><strong>{formatNumber(warehouse.flight_status.delay_minutes)}</strong></div>
                <div><span>Rejected raw rows</span><strong>{formatNumber(warehouse.quality.rejected_rows)}</strong></div>
                <div><span>Quality log entries</span><strong>{formatNumber(warehouse.quality.logged_changes)}</strong></div>
              </div>
            )}
            {!warehouse && !warehouseLoading && !warehouseError && <div className="empty-row">No warehouse summary is available.</div>}
          </article>
        </section>

        <section className="panel activity-panel" id="activity">
          <div className="panel-heading"><div><h2>Recent file activity</h2><p>Latest files and their current workflow status.</p></div><button className="text-button">View all <ArrowUpRight size={15}/></button></div>
          <div className="table-wrap"><table><thead><tr><th>FILE NAME</th><th>SIZE</th><th>STAGE</th><th>STATUS</th><th>LAST UPDATED</th><th></th></tr></thead><tbody>
            {filtered.map((item,i)=><tr key={`${item.name}-${i}`}><td><div className="file-cell"><span className={`file-icon ${item.type.toLowerCase()}`}>{fileIcon(item.type)}</span><b>{item.name}</b></div></td><td>{item.size}</td><td><span className="stage-label">{item.stage}</span></td><td><span className={`status-label ${item.status.toLowerCase().replace(/\s+/g, '-')}`}><span/> {item.status}</span>{item.detail && <small className="activity-status-detail">{item.detail}</small>}</td><td>{item.time}</td><td><button className="row-menu" aria-label="More options"><MoreHorizontal size={18}/></button></td></tr>)}
            {filtered.length === 0 && <tr><td colSpan="6" className="empty-row">No matching files found.</td></tr>}
          </tbody></table></div>
          <div className="table-footer">Showing {filtered.length} file{filtered.length !== 1 ? 's' : ''}<span><Clock3 size={14}/> Persisted backend upload activity</span></div>
        </section>
        <footer>© 2026 KMDW · Group 5 <span>Data Warehouse Platform</span></footer>
      </main>
    </div>
  );
}

export default App;