import { HomePage } from './pages/HomePage';
import { SharedFilePage } from './pages/SharedFilePage';

export function App() {
  const match = /^\/share\/([A-Za-z0-9_-]{43})\/?$/.exec(window.location.pathname);
  return match?.[1] ? <SharedFilePage token={match[1]} /> : <HomePage />;
}

export default App;
