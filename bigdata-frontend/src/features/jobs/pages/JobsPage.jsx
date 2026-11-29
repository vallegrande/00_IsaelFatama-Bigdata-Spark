import AsyncView from '../../../shared/ui/AsyncView'
import JobForm from '../components/JobForm'
import PipelineFlow from '../components/PipelineFlow'
import { useJobCatalog } from '../hooks/useJobCatalog'
import { useJobSubmission } from '../hooks/useJobSubmission'

export default function JobsPage() {
  const catalog = useJobCatalog()
  const submission = useJobSubmission()

  return (
    <div className="space-y-6">
      <PipelineFlow />
      <AsyncView loading={catalog.loading} error={catalog.error}>
        {catalog.data && (
          <JobForm {...catalog.data} onSubmit={submission.submit} sending={submission.sending} error={submission.error} />
        )}
      </AsyncView>
    </div>
  )
}
