# --- Build stage ---
FROM node:20-alpine AS build
WORKDIR /app
COPY package.json ./
RUN npm install
COPY . .
RUN npm run build

# --- Production stage ---
FROM nginx:alpine
ENV API_KEY=""
ENV NGINX_ENVSUBST_FILTER="^API_KEY$"
COPY --from=build /app/dist /usr/share/nginx/html
COPY security-headers.conf /etc/nginx/security-headers.conf
COPY 15-validate-api-key.sh /docker-entrypoint.d/15-validate-api-key.sh
RUN chmod +x /docker-entrypoint.d/15-validate-api-key.sh
COPY nginx.conf /etc/nginx/templates/default.conf.template
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
