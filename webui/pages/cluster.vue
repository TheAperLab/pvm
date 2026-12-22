<template>
  <div class="cluster-page">
    <div class="toolbar">
      <h1>{{ t('pages.cluster.title') }}</h1>
      <button type="button" class="btn btn-secondary" @click="refresh">{{ t('common.refresh') }}</button>
    </div>

    <p v-if="error" class="callout err" role="alert">{{ error }}</p>
    <p v-if="actionError" class="callout err" role="alert">{{ actionError }}</p>
    <p v-if="notice" class="callout ok" role="status">{{ notice }}</p>
    <p v-if="!data && !error" class="muted" role="status">{{ t('pages.cluster.loading') }}</p>

    <template v-if="data">
      <section class="glass-card" aria-labelledby="cluster-workers">
        <h2 id="cluster-workers">{{ t('pages.cluster.workers') }}</h2>
        <div v-if="nodes.length" class="table-container">
          <table>
            <thead>
              <tr>
                <th>{{ t('pages.cluster.worker') }}</th>
                <th>{{ t('pages.cluster.address') }}</th>
                <th>{{ t('pages.cluster.arch') }}</th>
                <th>{{ t('pages.cluster.slots') }}</th>
                <th>{{ t('pages.cluster.lastSeen') }}</th>
                <th>{{ t('common.status') }}</th>
                <th>{{ t('common.actions') }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="node in nodes" :key="node.id">
                <td>
                  {{ node.worker || node.id }}
                  <small v-if="node.worker && node.id !== node.worker" class="row-detail muted mono">{{ node.id }}</small>
                </td>
                <td class="mono">{{ node.address || '—' }}</td>
                <td>{{ node.arch }}</td>
                <td>{{ node.slots }}</td>
                <td>{{ formatDate(node.seen) }}</td>
                <td>
                  <span class="pill" :class="node.fenced ? 'block' : node.drain ? 'constrain' : 'approve'">
                    {{ t(`pages.cluster.nodeStates.${node.fenced ? 'fenced' : node.drain ? 'draining' : 'eligible'}`) }}
                  </span>
                </td>
                <td>
                  <button v-if="!node.fenced" type="button" class="btn btn-secondary" :disabled="actionDisabled" @click="toggleDrain(node)">
                    {{ t(node.drain ? 'pages.cluster.allowScheduling' : 'pages.cluster.drain') }}
                  </button>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="muted">{{ t('pages.cluster.noWorkers') }}</p>
      </section>

      <section class="glass-card" aria-labelledby="cluster-jobs">
        <h2 id="cluster-jobs">{{ t('pages.cluster.jobs') }}</h2>
        <form class="job-form" @submit.prevent="submitJob">
          <label>
            {{ t('pages.cluster.template') }}
            <input v-model.trim="form.template" required />
          </label>
          <label>
            {{ t('pages.cluster.cpu') }}
            <input v-model.number="form.cpu" type="number" min="1" max="64" step="1" required />
          </label>
          <label>
            {{ t('pages.cluster.memory') }}
            <input v-model.number="form.memoryMB" type="number" min="64" max="65536" step="1" required />
          </label>
          <button type="submit" class="btn btn-primary" :disabled="actionDisabled || !form.template">
            {{ t('pages.cluster.queue') }}
          </button>
        </form>
        <p v-if="jobs.some(job => job.phase === 'running' && !job.fenced)" class="muted checkpoint-hint">
          {{ t('pages.cluster.checkpointHint') }}
        </p>
        <div v-if="jobs.length" class="table-container">
          <table>
            <thead>
              <tr>
                <th>{{ t('pages.cluster.job') }}</th>
                <th>{{ t('pages.cluster.assignment') }}</th>
                <th>{{ t('pages.cluster.resources') }}</th>
                <th>{{ t('pages.cluster.checkpoint') }}</th>
                <th>{{ t('common.status') }}</th>
                <th>{{ t('common.actions') }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="job in jobs" :key="job.id">
                <td>
                  <span class="mono">{{ job.id }}</span>
                  <small class="row-detail muted mono">{{ job.template }}</small>
                </td>
                <td>
                  <span class="mono">{{ job.node || '—' }}</span>
                  <small v-if="job.sandbox" class="row-detail muted mono">{{ job.sandbox }}</small>
                </td>
                <td>{{ t('pages.cluster.jobResources', { cpu: job.cpu, mb: job.memoryMB }) }}</td>
                <td class="mono" :title="job.checkpoint">{{ job.checkpoint ? job.checkpoint.slice(0, 12) : '—' }}</td>
                <td>
                  <span class="pill" :class="job.error ? 'block' : job.phase === 'running' ? 'allow' : 'approve'">
                    {{ jobPhase(job.phase) }}
                  </span>
                  <small v-if="job.action" class="row-detail muted">{{ t(`pages.cluster.actions.${job.action}`) }}</small>
                  <small v-if="job.error" class="row-detail">{{ job.error }}</small>
                </td>
                <td>
                  <div class="job-actions">
                    <button v-for="action in jobActions(job)" :key="action" type="button" class="btn btn-secondary"
                      :disabled="actionDisabled" @click="requestJobAction(job, action)">
                      {{ t(`pages.cluster.actions.${action}`) }}
                    </button>
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="muted">{{ t('pages.cluster.noJobs') }}</p>
      </section>
    </template>
  </div>
</template>

<script setup>
import { computed, reactive, ref } from 'vue'
import { apiFetch, usePoll } from '~/composables/useApi'
import { useI18n } from '~/composables/useI18n'

const { t } = useI18n()
const { data, error, refresh } = usePoll(async () => {
  try {
    return await apiFetch('/api/cluster')
  } catch (e) {
    if (e.status === 404) throw new Error(t('pages.cluster.unavailable'))
    if (e.status === 403) throw new Error(t('pages.cluster.masterRequired'))
    throw e
  }
}, 4000)

const form = reactive({ template: '', cpu: 1, memoryMB: 256 })
const busy = ref(false)
const actionError = ref('')
const notice = ref('')
const actionDisabled = computed(() => busy.value || Boolean(error.value))
const entries = (map) => Object.entries(map || {}).sort(([a], [b]) => a.localeCompare(b))
const nodes = computed(() => entries(data.value?.nodes).map(([id, node]) => ({ ...node, id })))
const jobs = computed(() => entries(data.value?.jobs).map(([id, job]) => ({
  ...job,
  id,
  fenced: Boolean(data.value?.nodes?.[job.node]?.fenced)
})))

const formatDate = (value) => value ? new Date(value).toLocaleString() : '—'
const jobPhase = (phase) => {
  const key = `pages.cluster.phases.${phase}`
  const label = t(key)
  return label === key ? phase : label
}

const jobActions = (job) => {
  if (job.action) return []
  if (job.phase === 'parked') return ['resume']
  if (job.phase === 'running' && !job.fenced) return ['backup', 'park']
  return []
}

const apply = async (action) => {
  if (actionDisabled.value) return
  busy.value = true
  actionError.value = ''
  notice.value = ''
  try {
    notice.value = await action()
    await refresh()
  } catch (e) {
    actionError.value = e.message
  } finally {
    busy.value = false
  }
}

const submitJob = () => apply(async () => {
  const job = await apiFetch('/api/cluster/jobs', { method: 'POST', body: { ...form } })
  form.template = ''
  return t('pages.cluster.queued', { id: job.id })
})

const toggleDrain = (node) => apply(async () => {
  await apiFetch(`/api/cluster/nodes/${encodeURIComponent(node.id)}`, {
    method: 'PUT',
    body: { drain: !node.drain }
  })
  return t('pages.cluster.workerUpdated', { id: node.id })
})

const requestJobAction = (job, action) => {
  if ((action === 'backup' || action === 'park') && !confirm(t('pages.cluster.confirmCheckpoint', { id: job.id }))) return
  return apply(async () => {
    await apiFetch(`/api/cluster/jobs/${encodeURIComponent(job.id)}/${action}`, { method: 'POST' })
    return t('pages.cluster.actionAccepted', { id: job.id, action: t(`pages.cluster.actions.${action}`) })
  })
}
</script>

<style scoped>
.cluster-page .toolbar h1 {
  margin-bottom: 0;
}

.job-form,
.job-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: end;
  gap: 0.75rem;
}

.job-form label {
  display: grid;
  gap: 0.35rem;
}

.job-form label:first-child {
  flex: 1 1 14rem;
}

.job-form input[type="number"] {
  width: 9rem;
}

.checkpoint-hint {
  margin-block: 1rem;
}

.row-detail {
  display: block;
  margin-top: 0.3rem;
  overflow-wrap: anywhere;
}
</style>
