import { Navigate } from 'react-router-dom'

// Password signup is closed: accounts are created automatically on first
// OAuth sign-in. The login page carries the provider buttons.
export default function Register() {
  return <Navigate to="/login" replace />
}
