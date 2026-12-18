import logoTextDark from '@assets/logo-text-dark.svg?url';
import logoTextLight from '@assets/logo-text-light.svg?url';

import { cn } from '@/lib/cn';
import { appName } from '@/lib/shared';

// The logo with its name, dark on the light theme and white on the dark one.
export function Logo({ className }: { className?: string }) {
  return (
    <>
      <img src={logoTextDark} alt={appName} className={cn('w-auto dark:hidden', className)} />
      <img
        src={logoTextLight}
        alt={appName}
        className={cn('hidden w-auto dark:block', className)}
      />
    </>
  );
}
