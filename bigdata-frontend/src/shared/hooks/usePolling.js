import {useEffect, useState} from 'react'

export function usePolling(load, intervalMs, dependencies = []) {
    const [state, setState] = useState({data: null, error: '', loading: true})

    useEffect(() => {
        let active = true
        const tick = () =>
            load()
                .then((data) => active && setState({data, error: '', loading: false}))
                .catch((problem) => active && setState((previous) => ({
                    ...previous,
                    error: problem.message,
                    loading: false
                })))
        tick()
        const timer = setInterval(tick, intervalMs)
        return () => {
            active = false
            clearInterval(timer)
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, dependencies)

    return state
}
