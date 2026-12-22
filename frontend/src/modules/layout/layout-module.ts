import type { AppModule } from '@/modules/types';
import Layout from '@/modules/layout/components/layout.vue';
import routes from '@/modules/layout/layout-routes';

const components: AppModule['components'] = {
  'app-layout': Layout,
};

export default {
  components,
  routes,
} satisfies AppModule;
