export type Logger = (message: string) => void;

export function createLogger(component: string): Logger {
  return (message) => console.log(`${new Date().toISOString()} [${component}] ${message}`);
}
