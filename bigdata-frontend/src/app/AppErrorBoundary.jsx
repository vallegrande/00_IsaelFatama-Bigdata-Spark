import { Component } from 'react'

export class AppErrorBoundary extends Component {
  state = { error: null }

  static getDerivedStateFromError(error) {
    return { error }
  }

  render() {
    if (!this.state.error) {
      return this.props.children
    }
    return (
      <div className="flex min-h-screen items-center justify-center p-6">
        <div className="max-w-md rounded-xl border border-line bg-white p-6 text-center">
          <h1 className="text-lg font-bold">Algo salió mal en la pantalla</h1>
          <p className="mt-2 text-sm text-muted">{this.state.error.message}</p>
          <button
            onClick={() => window.location.reload()}
            className="mt-4 rounded-lg bg-brand-600 px-4 py-2 text-sm font-bold text-white hover:bg-brand-700"
          >
            Recargar
          </button>
        </div>
      </div>
    )
  }
}
