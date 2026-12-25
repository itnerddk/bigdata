FROM node:24-alpine AS build

WORKDIR /app

COPY services/frontend/package*.json ./
RUN npm ci

COPY services/frontend/ .
RUN npm run build

FROM nginx:1.27-alpine

COPY services/dashboard/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80
