import { useState } from 'react'
import { useNavigate } from 'react-router'
import { jobsApi } from '../api/jobsApi'

export function useJobSubmission() {
  const navigate = useNavigate()
  const [sending, setSending] = useState(false)
  const [error, setError] = useState('')

  async function submit(job, { dataset, sourceExecutionId }) {
    setError('')
    setSending(true)
    try {
      await jobsApi.launch({
        jobType: job.type,
        dataset: job.input === 'DATASET' ? dataset : null,
        sourceExecutionId: job.input === 'EXECUTION' ? sourceExecutionId : null,
      })
      navigate('/ejecuciones')
    } catch (problem) {
      setError(problem.message)
    } finally {
      setSending(false)
    }
  }

  return { submit, sending, error }
}
